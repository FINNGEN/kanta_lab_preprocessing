#!/usr/bin/env python3
"""SQL over the pos/neg review files, for the /update-posneg skill. Reads a query on stdin.

Views (short column names: OMOP, TEXT, IS_POS, DECIDED, DESC, COUNT, Npeople, NOTES; all strings):
  m  the table in the working tree (src/kanta/engine/data/pos_text_mapping.tsv)
  h  the same table at git HEAD (for the report)
  t  the tally (kanta.learn.posneg's pos_text_tally.tsv)
  d  the decisions so far (<work>/decisions.tsv: OMOP, TEXT, IS_POS, NOTES; the last line per key wins)
  dec   the evidence: decided rows (DECIDED 1, or answered in d) with OMOP, TEXT, IS_POS, DESC, COUNT
  cand  what is left to review: tally keys not in the table (status 'new') and table rows with DECIDED 0
        ('undecided'), not answered in d yet; COUNT/Npeople from the tally when it has the key. Test keys whose text
        has a '*' row (table or d) are left out: the '*' row decides them.
Macros (regex, for similar texts): norm(x) lowercase with only letters/digits/+ kept; words(x) its pos/neg words
(e.g. 'negat' or 'neg,pos'); template(x) norm(x) with every pos/neg word replaced by '#' ("Tulos: NEG" and
"tulos POS" -> 'tulos#'); start(x) its first 40 letters/digits, lowercase (lab reports that share their opening
sentence but differ in appended fields); plus(x) its '+' grades (e.g. '++', '1+', '(+)'). Order by CAST(COUNT AS BIGINT).

  q.py < query.sql                        print the result (several statements, each ending in ';' at a line end:
                                          each result printed; --save/--out take the last)
  q.py --save batch < query.sql           also save it as <work>/batch.tsv, numbered k = 1..n (needs OMOP, TEXT)
  q.py --decide "1=1 2=0 3=NA 4-9=1"      record answers for the saved batch's rows
  q.py --decide "3=NA" --note 3 "text"    ... with a NOTES text
  q.py --out FILE < query.sql             write the result as the table (full column names, tab, LF, no quoting)
  q.py --card --propose 0 --why "reason"  the saved entry (batch.tsv, k = 1) as a card: the key in a box, the
                                          proposal under it, then status, evidence and the entries left
"""
import argparse
import csv
import io
import re
import subprocess
import sys
import textwrap
from pathlib import Path

import duckdb
import pandas as pd

from kanta import config

FULL = {"OMOP": "harmonization_omop::OMOP_ID", "TEXT": "MEASUREMENT_FREE_TEXT", "IS_POS": "extracted::IS_POS"}
SHORT = {v: k for k, v in FULL.items()}
TABLE_COLS = ["OMOP", "TEXT", "IS_POS", "DECIDED", "DESC", "COUNT", "Npeople", "NOTES"]
DEC_COLS = ["OMOP", "TEXT", "IS_POS", "NOTES"]


# the pos/neg word forms, from a word start: not post…, not gram-positiivinen; glued text keeps only the form (negathpv -> negat)
START = 40  # characters of normalised text compared by start(x): lab reports that share their opening sentence
POSNEG_WORD = r"\b(negatiivi[a-zåäö]*|negativ[a-z]*|negat|neg|positiivi[a-zåäö]*|positiv[a-z]*|posit|pos\b)"
MACROS = [
    "CREATE MACRO norm(x) AS regexp_replace(lower(x), '[^0-9a-zåäö+]', '', 'g')",
    f"CREATE MACRO words(x) AS array_to_string(list_sort(list_distinct(regexp_extract_all(lower(x), '{POSNEG_WORD}'))), ',')",
    f"CREATE MACRO template(x) AS regexp_replace(regexp_replace(lower(x), '{POSNEG_WORD}', '#', 'g'), '[^0-9a-zåäö+#]', '', 'g')",
    f"CREATE MACRO start(x) AS left(regexp_replace(lower(x), '[^0-9a-zåäö]', '', 'g'), {START})",
    r"CREATE MACRO plus(x) AS array_to_string(list_sort(list_distinct(regexp_extract_all(x, '\(?[0-9]?\s?\+{1,4}\)?'))), ',')",
]


def read(src) -> pd.DataFrame:
    return pd.read_csv(src, sep="\t", dtype=str, keep_default_na=False, quoting=csv.QUOTE_NONE).rename(columns=SHORT)


def write(df: pd.DataFrame, path: Path, cols: list[str], full_names: bool):
    bad = df[cols].apply(lambda c: c.astype(str).str.contains(r"[\t\r\n]")).any(axis=1)
    if bad.any():
        sys.exit(f"{int(bad.sum())} row(s) with a tab or newline in a field: not written")
    head = [FULL.get(c, c) for c in cols] if full_names else cols
    lines = ["\t".join(head)] + ["\t".join(map(str, r)) for r in df[cols].itertuples(index=False)]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def connect(args) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    for macro in MACROS:
        con.execute(macro)
    m = read(args.table)
    rel = config.POS_TEXT_MAP_FILE.resolve().relative_to(config.REPO_DIR)
    head = subprocess.run(["git", "-C", str(config.REPO_DIR), "show", f"HEAD:{rel}"], capture_output=True, text=True)
    h = read(io.StringIO(head.stdout)) if head.returncode == 0 else m.iloc[:0]
    if not Path(args.tally).is_file():
        sys.exit(f"no tally at {args.tally}")
    t = read(args.tally)
    dec = Path(args.work) / "decisions.tsv"
    d = read(dec).drop_duplicates(["OMOP", "TEXT"], keep="last") if dec.exists() else pd.DataFrame(columns=DEC_COLS)
    for name, df in (("m", m), ("h", h), ("t", t), ("d", d)):
        con.register(f"_{name}", df.astype("string"))  # string even when empty (duckdb would guess a type)
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM _{name}")
    con.execute(DEC_VIEW)
    con.execute(CAND_VIEW)
    return con


DEC_VIEW = """CREATE VIEW dec AS
SELECT OMOP, TEXT, IS_POS, "DESC", COUNT FROM m
WHERE DECIDED='1' AND NOT EXISTS (SELECT 1 FROM d WHERE d.OMOP=m.OMOP AND d.TEXT=m.TEXT)
UNION ALL
SELECT d.OMOP, d.TEXT, d.IS_POS, coalesce(m."DESC", t."DESC") "DESC", coalesce(t.COUNT, m.COUNT, '0') COUNT
FROM d LEFT JOIN m USING (OMOP, TEXT) LEFT JOIN t USING (OMOP, TEXT)"""

CAND_VIEW = """CREATE VIEW cand AS
WITH c AS (
  SELECT t.OMOP, t.TEXT, t."DESC", t.COUNT, t.Npeople, 'new' status FROM t
  WHERE NOT EXISTS (SELECT 1 FROM m WHERE m.OMOP=t.OMOP AND m.TEXT=t.TEXT)
  UNION ALL
  SELECT m.OMOP, m.TEXT, m."DESC", coalesce(t.COUNT, m.COUNT), coalesce(t.Npeople, m.Npeople), 'undecided'
  FROM m LEFT JOIN t USING (OMOP, TEXT) WHERE m.DECIDED='0')
SELECT * FROM c
WHERE NOT EXISTS (SELECT 1 FROM d WHERE d.OMOP=c.OMOP AND d.TEXT=c.TEXT)
  AND (c.OMOP='*' OR c.TEXT NOT IN (SELECT TEXT FROM m WHERE OMOP='*' UNION SELECT TEXT FROM d WHERE OMOP='*'))"""


BOX = 68  # inner width of the card's box


def card(args):
    """The entry being decided, for the question: TEXT and OMOP boxed, the proposal under the box, then the rest."""
    r = read(Path(args.work) / "batch.tsv").iloc[0].to_dict()
    any_test = r["OMOP"] == "*"
    lines = textwrap.wrap(r["TEXT"], BOX - 9, break_long_words=True, break_on_hyphens=False) or [""]
    omop = "*   (any test)" if any_test else f"{r['OMOP']}   {r.get('DESC', '')}"
    omop_lines = textwrap.wrap(omop, BOX - 9) or [""]
    body = [f"TEXT   {lines[0]}"] + [f"       {x}" for x in lines[1:]]
    body += [f"OMOP   {omop_lines[0]}"] + [f"       {x}" for x in omop_lines[1:]]
    out = ["╔══ DECIDING " + "═" * (BOX - 12) + "╗"]
    out += [f"║  {x.ljust(BOX - 2)}║" for x in body]
    out += ["╚" + "═" * BOX + "╝"]
    out += [f"  PROPOSED   {args.propose}   {args.why or ''}".rstrip(), ""]

    def has(v):
        return v not in ("", "NA") and not re.fullmatch(r"1:0 0:0 NA:0", v)

    ev = []
    if any_test:
        for col, label in (("same_norm", "same text"), ("same_template", "same template"), ("same_start", "same start")):
            if has(r.get(col, "")):
                ev.append(f"{label}:  {r[col]}")
        if r.get("words", "") not in ("", "NA") and has(r.get("same_words", "")):
            ev.append(f"word '{r['words']}':  {r['same_words']}")
        copies = len(r["test_rows"].split()) if has(r.get("test_rows", "")) else 0
    else:
        for col, label in (("same_text", "same text on other tests"), ("same_test", "same test")):
            if has(r.get(col, "")):
                ev.append(f"{label}:  {r[col]}")
        if r.get("grade", "") not in ("", "NA") and has(r.get("same_grade", "")):
            ev.append(f"same grade '{r['grade']}':  {r['same_grade']}")
        copies = None
    con = connect(args)
    left = con.sql(f"SELECT count(*) FROM cand WHERE {'OMOP=' if any_test else 'OMOP<>'}'*'").fetchone()[0]
    out.append(f"  status     {r['status']} · {r['COUNT']} rows · {r['Npeople']} people")
    out += [f"  {'evidence' if i == 0 else '':<9}  {x}" for i, x in enumerate(ev or ["none"])]
    if copies is not None:
        out.append(f"  copies to  {copies} test row{'s' if copies != 1 else ''}" if copies else "  copies to  no test rows")
    out.append(f"  {'':<9}  [{left} left in this pass, this one included]")
    print("\n".join(out))


def ids(spec: str) -> list[int]:
    a, _, b = spec.partition("-")
    return list(range(int(a), int(b or a) + 1))


def decide(args):
    work = Path(args.work)
    batch = read(work / "batch.tsv").set_index("k")
    notes = {k: v for k, v in (args.note or [])}
    rows = []
    for item in args.decide.replace(",", " ").split():
        spec, _, value = item.partition("=")
        value = "NA" if value.upper() == "NA" else value
        if value not in ("0", "1", "NA"):
            sys.exit(f"{item}: the value must be 0, 1 or NA")
        for k in ids(spec):
            r = batch.loc[str(k)]
            rows.append({"OMOP": r["OMOP"], "TEXT": r["TEXT"], "IS_POS": value, "NOTES": notes.get(str(k), "")})
    dec = work / "decisions.tsv"
    old = read(dec) if dec.exists() else pd.DataFrame(columns=DEC_COLS)
    write(pd.concat([old, pd.DataFrame(rows, columns=DEC_COLS)], ignore_index=True), dec, DEC_COLS, False)
    for r in rows:
        print(f"  {r['OMOP']}\t{r['TEXT']!r}\t-> {r['IS_POS']}" + (f"\t({r['NOTES']})" if r["NOTES"] else ""))
    print(f"{len(rows)} decision(s) recorded in {dec}")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0], epilog=__doc__.split("\n", 2)[2],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--table", default=str(config.POS_TEXT_MAP_FILE),
                    help="the table read as view m (default %(default)s; h is always the committed one at HEAD)")
    ap.add_argument("--tally", help="the learner's tally, pos_text_tally.tsv (required, except with --decide)")
    ap.add_argument("--work", default="/mnt/disks/data/claude/update_posneg", help="decisions folder (default %(default)s)")
    ap.add_argument("--save", metavar="NAME", help="save the result as <work>/NAME.tsv with a k column")
    ap.add_argument("--decide", metavar="ANSWERS", help='answers for the saved batch: "1=1 2=0 3-5=NA"')
    ap.add_argument("--note", nargs=2, action="append", metavar=("K", "TEXT"), help="NOTES for batch row K")
    ap.add_argument("--out", metavar="FILE", help="write the result as the table")
    ap.add_argument("--card", action="store_true", help="print the saved entry as a card (with --propose, --why)")
    ap.add_argument("--propose", default="?", help="the proposed value, for --card")
    ap.add_argument("--why", help="the proposal's source and reason, for --card")
    args = ap.parse_args()
    Path(args.work).mkdir(parents=True, exist_ok=True)
    if args.decide:
        return decide(args)
    if not args.tally:
        sys.exit("pass --tally <pos_text_tally.tsv>")
    if args.card:
        return card(args)

    con = connect(args)
    statements = [st for st in re.split(r";[ \t]*(?:\n|$)", sys.stdin.read()) if st.strip()]
    *before, last = statements or ["SELECT 'no query' AS error"]
    for st in before:  # several statements: each result printed (CREATE etc. print nothing), --save/--out take the last
        rel = con.sql(st)
        if rel is not None:
            show(rel.df())
    df = con.sql(last).df().fillna("NA").astype(str)
    if args.out:
        missing = [c for c in TABLE_COLS if c not in df.columns]
        if missing:
            sys.exit(f"--out needs the table's columns; missing {missing}")
        write(df, Path(args.out), TABLE_COLS, True)
        print(f"wrote {args.out} ({len(df)} rows)")
        return
    if args.save:
        df.insert(0, "k", [str(i) for i in range(1, len(df) + 1)])
        write(df, Path(args.work) / f"{args.save}.tsv", list(df.columns), False)
    show(df)


def show(df: pd.DataFrame):
    with pd.option_context("display.max_rows", 500, "display.max_colwidth", 90, "display.width", 250):
        print(df.to_string(index=False, justify="left", max_colwidth=120) if len(df) else "(no rows)")


if __name__ == "__main__":
    main()

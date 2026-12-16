#!/usr/bin/env python3
"""SQL over a table review, for the review skills (/update-posneg, /update-ref). Reads a query on stdin.

A review compares a curated engine table with a learner's tally, one entry at a time, and records the answers. What
is skill-specific (the table and its columns, the extra views and macros, what an answer may be, the card) is in the
skill's spec.py, given with --spec. Views every review has (short column names from the spec; all strings):
  m  the table in the working tree (or --table)
  h  the same table at git HEAD (for the report)
  t  the tally (--tally)
  d  the answers so far (<work>/decisions.tsv; the last line per key wins)
plus the spec's views (usually dec, the evidence, and cand, what is left to review).

  review.py --spec S --tally T < query.sql        print the result (several statements, each ending in ';' at a line
                                                  end: each result printed; --save/--out take the last)
  review.py ... --save batch < query.sql          also save it as <work>/batch.tsv, numbered k = 1..n
  review.py --spec S --decide "1=<answer>"        record answers for the saved batch's rows ("1=a 2=b 3-5=c")
  review.py ... --decide "1=<a>" --note 1 "text"  ... with a NOTES text
  review.py ... --out FILE < query.sql            write the result as the table (full column names, tab, LF, no quoting)
  review.py ... --card --propose <a> --why "..."  the saved entry (batch.tsv, k = 1) as a card: the key boxed, the
                                                  proposal under it, then the spec's evidence lines
"""
import argparse
import csv
import importlib.util
import io
import re
import subprocess
import sys
import textwrap
from pathlib import Path

import duckdb
import pandas as pd

from kanta import config

BOX = 68  # inner width of the card's box


def load_spec(path: str):
    spec = importlib.util.spec_from_file_location("review_spec", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def read(S, src) -> pd.DataFrame:
    short = {v: k for k, v in S.FULL.items()}
    return pd.read_csv(src, sep="\t", dtype=str, keep_default_na=False, quoting=csv.QUOTE_NONE,
                       escapechar=S.ESCAPECHAR).rename(columns=short)


def write(S, df: pd.DataFrame, path: Path, cols: list[str], full_names: bool):
    """Tab-joined, LF, no quoting: a field with a tab or newline (or a backslash, where the table is read with an
    escape character) can't be written, so nothing is."""
    bad_chars = r"[\t\r\n\\]" if S.ESCAPECHAR else r"[\t\r\n]"
    bad = df[cols].apply(lambda c: c.astype(str).str.contains(bad_chars)).any(axis=1)
    if bad.any():
        sys.exit(f"{int(bad.sum())} row(s) with a tab, newline or backslash in a field: not written")
    head = [S.FULL.get(c, c) for c in cols] if full_names else cols
    lines = ["\t".join(head)] + ["\t".join(map(str, r)) for r in df[cols].itertuples(index=False)]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def decisions(S, work: Path) -> pd.DataFrame:
    dec = work / "decisions.tsv"
    if not dec.exists():
        return pd.DataFrame(columns=S.DEC_COLS)
    return read(S, dec).drop_duplicates(S.KEY, keep="last")


def connect(S, args) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    for macro in S.MACROS:
        con.execute(macro)
    m = read(S, args.table)
    rel = S.TABLE_FILE.resolve().relative_to(config.REPO_DIR)
    head = subprocess.run(["git", "-C", str(config.REPO_DIR), "show", f"HEAD:{rel}"], capture_output=True, text=True)
    h = read(S, io.StringIO(head.stdout)) if head.returncode == 0 else m.iloc[:0]
    if not Path(args.tally).is_file():
        sys.exit(f"no tally at {args.tally}")
    t = read(S, args.tally)
    d = decisions(S, Path(args.work))
    for name, df in (("m", m), ("h", h), ("t", t), ("d", d)):
        con.register(f"_{name}", df.astype("string"))  # string even when empty (duckdb would guess a type)
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM _{name}")
    for view in S.VIEWS:
        con.execute(view)
    return con


def box(fields: list[tuple[str, str]], propose: str | None, why: str | None) -> list[str]:
    """The top of a card: the fields being decided in a box (label, value; long values wrapped), the proposal under it
    (none when propose is None: the card shows it its own way)."""
    width = max(len(label) for label, _ in fields)
    body = []
    for label, value in fields:
        wrapped = textwrap.wrap(value, BOX - width - 5, break_long_words=True, break_on_hyphens=False) or [""]
        body += [f"{label.ljust(width)}   {wrapped[0]}"] + [f"{'':<{width}}   {x}" for x in wrapped[1:]]
    out = ["╔══ DECIDING " + "═" * (BOX - 12) + "╗"]
    out += [f"║  {x.ljust(BOX - 2)}║" for x in body]
    out += ["╚" + "═" * BOX + "╝"]
    if propose is not None:
        out += [f"  PROPOSED   {propose}   {why or ''}".rstrip(), ""]
    return out


def lines(label_values: list[tuple[str, str]]) -> list[str]:
    """The card's lines under the box: '  label      value', the label left out on continuation lines."""
    return [f"  {label:<9}  {value}" for label, value in label_values]


def ids(spec: str) -> list[int]:
    a, _, b = spec.partition("-")
    return list(range(int(a), int(b or a) + 1))


def decide(S, args):
    work = Path(args.work)
    batch = read(S, work / "batch.tsv").set_index("k")
    notes = {k: v for k, v in (args.note or [])}
    rows = []
    for item in args.decide.split():
        spec, _, value = item.partition("=")
        try:
            answer = S.answer(value)
        except ValueError as e:
            sys.exit(f"{item}: {e}")
        for k in ids(spec):
            r = batch.loc[str(k)]
            rows.append({**{c: r[c] for c in S.KEY}, **answer, "NOTES": notes.get(str(k), "")})
    dec = work / "decisions.tsv"
    old = read(S, dec) if dec.exists() else pd.DataFrame(columns=S.DEC_COLS)
    write(S, pd.concat([old, pd.DataFrame(rows, columns=S.DEC_COLS)], ignore_index=True), dec, S.DEC_COLS, False)
    for r in rows:
        key = "\t".join(repr(r[c]) if i else r[c] for i, c in enumerate(S.KEY))
        given = " ".join(f"{c}={r[c]}" for c in S.DEC_COLS if c not in S.KEY + ["NOTES"] and r[c] != "")
        print(f"  {key}\t-> {given or '(empty)'}" + (f"\t({r['NOTES']})" if r["NOTES"] else ""))
    print(f"{len(rows)} decision(s) recorded in {dec}")


def show(df: pd.DataFrame):
    with pd.option_context("display.max_rows", 500, "display.max_colwidth", 90, "display.width", 250):
        print(df.to_string(index=False, justify="left", max_colwidth=120) if len(df) else "(no rows)")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0], epilog=__doc__.split("\n", 2)[2],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--spec", required=True, help="the skill's spec.py")
    ap.add_argument("--table", help="the table read as view m (default: the spec's table; h is always the one at HEAD)")
    ap.add_argument("--tally", help="the learner's tally (required, except with --decide)")
    ap.add_argument("--work", help="decisions folder (default: the spec's)")
    ap.add_argument("--save", metavar="NAME", help="save the result as <work>/NAME.tsv with a k column")
    ap.add_argument("--decide", metavar="ANSWERS", help='answers for the saved batch: "1=<a> 2=<b> 3-5=<c>"')
    ap.add_argument("--note", nargs=2, action="append", metavar=("K", "TEXT"), help="NOTES for batch row K")
    ap.add_argument("--out", metavar="FILE", help="write the result as the table")
    ap.add_argument("--card", action="store_true", help="print the saved entry as a card (with --propose, --why)")
    ap.add_argument("--propose", default="?", help="the proposed answer, for --card")
    ap.add_argument("--why", help="the proposal's source and reason, for --card")
    args = ap.parse_args()
    S = load_spec(args.spec)
    args.table = args.table or str(S.TABLE_FILE)
    args.work = args.work or S.WORK
    Path(args.work).mkdir(parents=True, exist_ok=True)
    if args.decide:
        return decide(S, args)
    if not args.tally:
        sys.exit(f"pass --tally <{S.TALLY_NAME}>")
    con = connect(S, args)
    if args.card:
        r = read(S, Path(args.work) / "batch.tsv").iloc[0].to_dict()
        print("\n".join(S.card(r, con, args, box, lines)))
        return

    statements = [st for st in re.split(r";[ \t]*(?:\n|$)", sys.stdin.read()) if st.strip()]
    *before, last = statements or ["SELECT 'no query' AS error"]
    for st in before:  # several statements: each result printed (CREATE etc. print nothing), --save/--out take the last
        rel = con.sql(st)
        if rel is not None:
            show(rel.df())
    df = con.sql(last).df().fillna(S.NA).astype(str)
    if args.out:
        missing = [c for c in S.TABLE_COLS if c not in df.columns]
        if missing:
            sys.exit(f"--out needs the table's columns; missing {missing}")
        write(S, df, Path(args.out), S.TABLE_COLS, True)
        print(f"wrote {args.out} ({len(df)} rows)")
        return
    if args.save:
        df.insert(0, "k", [str(i) for i in range(1, len(df) + 1)])
        write(S, df, Path(args.work) / f"{args.save}.tsv", list(df.columns), False)
    show(df)


if __name__ == "__main__":
    main()

"""The /update-posneg review, for ../_shared/review.py: pos_text_mapping.tsv against kanta.learn.posneg's tally.

Short columns: OMOP, TEXT, IS_POS, DECIDED, DESC, COUNT, Npeople, NOTES. Views besides m, h, t, d:
  dec   the evidence: decided rows (DECIDED 1, or answered in d) with OMOP, TEXT, IS_POS, DESC, COUNT
  cand  what is left to review: tally keys not in the table (status 'new') and table rows with DECIDED 0
        ('undecided'), not answered in d or passed (p) yet; COUNT/Npeople from the tally when it has the key. Test keys whose text
        has a '*' row (table or d) are left out: the '*' row decides them.
Macros (regex, for similar texts): norm(x) lowercase with only letters/digits/+ kept; words(x) its pos/neg words
(e.g. 'negat' or 'neg,pos'); template(x) norm(x) with every pos/neg word replaced by '#' ("Tulos: NEG" and
"tulos POS" -> 'tulos#'); start(x) its first 40 letters/digits, lowercase (lab reports that share their opening
sentence but differ in appended fields); plus(x) its '+' grades (e.g. '++', '1+', '(+)'). Order by CAST(COUNT AS BIGINT).
An answer is 0, 1 or NA (or pass, handled by review.py).
"""
import re
from pathlib import Path

from kanta import config

TABLE_FILE = config.POS_TEXT_MAP_FILE
TALLY_NAME = "pos_text_tally.tsv"
WORK = "/mnt/disks/data/claude/update_posneg"
FULL = {"OMOP": "harmonization_omop::OMOP_ID", "TEXT": "MEASUREMENT_FREE_TEXT", "IS_POS": "extracted::IS_POS"}
TABLE_COLS = ["OMOP", "TEXT", "IS_POS", "DECIDED", "DESC", "COUNT", "Npeople", "NOTES"]
KEY = ["OMOP", "TEXT"]
DEC_COLS = ["OMOP", "TEXT", "IS_POS", "NOTES"]
NA = "NA"  # what an empty value is written as
ESCAPECHAR = None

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

VIEWS = [
    """CREATE VIEW dec AS
SELECT OMOP, TEXT, IS_POS, "DESC", COUNT FROM m
WHERE DECIDED='1' AND NOT EXISTS (SELECT 1 FROM d WHERE d.OMOP=m.OMOP AND d.TEXT=m.TEXT)
UNION ALL
SELECT d.OMOP, d.TEXT, d.IS_POS, coalesce(m."DESC", t."DESC") "DESC", coalesce(t.COUNT, m.COUNT, '0') COUNT
FROM d LEFT JOIN m USING (OMOP, TEXT) LEFT JOIN t USING (OMOP, TEXT)""",
    """CREATE VIEW cand AS
WITH c AS (
  SELECT t.OMOP, t.TEXT, t."DESC", t.COUNT, t.Npeople, 'new' status FROM t
  WHERE NOT EXISTS (SELECT 1 FROM m WHERE m.OMOP=t.OMOP AND m.TEXT=t.TEXT)
  UNION ALL
  SELECT m.OMOP, m.TEXT, m."DESC", coalesce(t.COUNT, m.COUNT), coalesce(t.Npeople, m.Npeople), 'undecided'
  FROM m LEFT JOIN t USING (OMOP, TEXT) WHERE m.DECIDED='0')
SELECT * FROM c
WHERE NOT EXISTS (SELECT 1 FROM d WHERE d.OMOP=c.OMOP AND d.TEXT=c.TEXT)
  AND NOT EXISTS (SELECT 1 FROM p WHERE p.OMOP=c.OMOP AND p.TEXT=c.TEXT)
  AND (c.OMOP='*' OR c.TEXT NOT IN (SELECT TEXT FROM m WHERE OMOP='*' UNION SELECT TEXT FROM d WHERE OMOP='*'))""",
]


def answer(value: str) -> dict:
    value = "NA" if value.upper() == "NA" else value
    if value not in ("0", "1", "NA"):
        raise ValueError("the value must be 0, 1 or NA")
    return {"IS_POS": value}


SHOW_PER_VALUE = 3  # same-start texts shown per value
TAIL = 80  # characters of each text shown after the shared start


def _lcp(texts: list[str]) -> str:
    """The longest common start of the texts, cut back to a word end (a space or punctuation)."""
    first, last = min(texts), max(texts)
    i = 0
    while i < min(len(first), len(last)) and first[i] == last[i]:
        i += 1
    shared = first[:i]
    if i < len(first) and i < len(last) and re.search(r"\w$", shared):
        shared = re.sub(r"\w+$", "", shared)
    return shared


def _tail(text: str, shared: str) -> str:
    rest = text[len(shared):]
    if not rest:
        return "(nothing after the shared start)"
    return ("…" if shared else "") + (rest if len(rest) <= TAIL else rest[:TAIL - 1] + "…")


def same_start_lines(text: str, count: str, con, work: str) -> list[str]:
    """The decided '*' texts that open like this one (start(x)) but read differently (template(x)), as a table: a count
    per value, the start they all share, then IS_POS, rows and the text after the shared start, this entry first and
    per value the texts with the most rows. Every one of them, full text, goes to <work>/same_start.tsv."""
    tsv = Path(work) / "same_start.tsv"
    rows = con.execute(
        "SELECT TEXT, IS_POS, CAST(COUNT AS BIGINT) n FROM dec WHERE OMOP='*' AND start(TEXT)=start($1) "
        "AND template(TEXT)<>template($1) ORDER BY n DESC, TEXT", [text]).fetchall()
    if not rows:
        tsv.unlink(missing_ok=True)
        return []
    by_value = {}
    for t, v, n in rows:
        by_value.setdefault(v, []).append((t, n))
    order = [v for v in ("1", "0", "NA") if v in by_value] + [v for v in by_value if v not in ("1", "0", "NA")]
    this_n = int(count) if count.isdigit() else 0
    full = [("this", this_n, text)] + [(v, n, t) for v in order for t, n in by_value[v]]
    tsv.write_text("IS_POS\tCOUNT\tTEXT\n" + "".join(f"{v}\t{n}\t{t}\n" for v, n, t in full), encoding="utf-8")

    shown = [("this", this_n, text)]
    for v in order:
        shown += [(v, n, t) for t, n in by_value[v][:SHOW_PER_VALUE]]
        if len(by_value[v]) > SHOW_PER_VALUE:
            shown.append((v, None, f"… {len(by_value[v]) - SHOW_PER_VALUE} more"))
    shared = _lcp([t for v, n, t in shown if n is not None])
    width = max(len("rows"), *(len(f"{n:,}") for _, n, _ in shown if n is not None))
    summary = " · ".join(f"{v} on {len(by_value[v])} ({sum(n for _, n in by_value[v]):,} rows)" for v in order)
    out = [f"same start: {len(rows)} decided text{'s' if len(rows) != 1 else ''} · {summary}"]
    if shared:
        out.append(f'shared start "{shared}"')
    out.append("")
    out.append(f"  {'IS_POS':<6}  {'rows':>{width}}  text" + (" (after the shared start)" if shared else ""))
    out.append(f"  {'─' * 6}  {'─' * width}  {'─' * (TAIL + 1)}")
    for v, n, t in shown:
        if n is None:
            out.append(f"  {v:<6}  {'':>{width}}  {t}")
        else:
            out.append(f"  {v:<6}  {n:>{width},}  {_tail(t, shared)}")
    out.append("")
    out.append(f"all {len(rows)}, full text: {tsv}")
    return out


def card(r: dict, con, args, box, lines) -> list[str]:
    """TEXT and OMOP boxed, the proposal under the box, then status, evidence, copies and the entries left."""
    any_test = r["OMOP"] == "*"
    omop = "*   (any test)" if any_test else f"{r['OMOP']}   {r.get('DESC', '')}"
    out = box([("TEXT", r["TEXT"]), ("OMOP", omop)], args.propose, args.why)

    def has(v):
        return v not in ("", "NA") and not re.fullmatch(r"1:0 0:0 NA:0", v)

    ev = []
    if any_test:
        for col, label in (("same_norm", "same text"), ("same_template", "same template")):
            if has(r.get(col, "")):
                ev.append(f"{label}:  {r[col]}")
        ev += same_start_lines(r["TEXT"], r["COUNT"], con, args.work)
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
    scope = f"{'OMOP=' if any_test else 'OMOP<>'}'*'"
    left = con.sql(f"SELECT count(*) FROM cand WHERE {scope}").fetchone()[0]
    passed = con.sql(f"SELECT count(*) FROM p WHERE {scope}").fetchone()[0]
    rest = [("status", f"{r['status']} · {r['COUNT']} rows · {r['Npeople']} people")]
    rest += [("evidence" if i == 0 else "", x) for i, x in enumerate(ev or ["none"])]
    if copies is not None:
        rest.append(("copies to", f"{copies} test row{'s' if copies != 1 else ''}" if copies else "no test rows"))
    rest.append(("", f"[{left} left in this pass, this one included" + (f"; {passed} passed" if passed else "") + "]"))
    return out + lines(rest)

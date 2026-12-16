"""The /update-posneg review, for ../_shared/review.py: pos_text_mapping.tsv against kanta.learn.posneg's tally.

Short columns: OMOP, TEXT, IS_POS, DECIDED, DESC, COUNT, Npeople, NOTES. Views besides m, h, t, d:
  dec   the evidence: decided rows (DECIDED 1, or answered in d) with OMOP, TEXT, IS_POS, DESC, COUNT
  cand  what is left to review: tally keys not in the table (status 'new') and table rows with DECIDED 0
        ('undecided'), not answered in d yet; COUNT/Npeople from the tally when it has the key. Test keys whose text
        has a '*' row (table or d) are left out: the '*' row decides them.
Macros (regex, for similar texts): norm(x) lowercase with only letters/digits/+ kept; words(x) its pos/neg words
(e.g. 'negat' or 'neg,pos'); template(x) norm(x) with every pos/neg word replaced by '#' ("Tulos: NEG" and
"tulos POS" -> 'tulos#'); start(x) its first 40 letters/digits, lowercase (lab reports that share their opening
sentence but differ in appended fields); plus(x) its '+' grades (e.g. '++', '1+', '(+)'). Order by CAST(COUNT AS BIGINT).
An answer is 0, 1 or NA.
"""
import re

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
  AND (c.OMOP='*' OR c.TEXT NOT IN (SELECT TEXT FROM m WHERE OMOP='*' UNION SELECT TEXT FROM d WHERE OMOP='*'))""",
]


def answer(value: str) -> dict:
    value = "NA" if value.upper() == "NA" else value
    if value not in ("0", "1", "NA"):
        raise ValueError("the value must be 0, 1 or NA")
    return {"IS_POS": value}


def card(r: dict, con, args, box, lines) -> list[str]:
    """TEXT and OMOP boxed, the proposal under the box, then status, evidence, copies and the entries left."""
    any_test = r["OMOP"] == "*"
    omop = "*   (any test)" if any_test else f"{r['OMOP']}   {r.get('DESC', '')}"
    out = box([("TEXT", r["TEXT"]), ("OMOP", omop)], args.propose, args.why)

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
    left = con.sql(f"SELECT count(*) FROM cand WHERE {'OMOP=' if any_test else 'OMOP<>'}'*'").fetchone()[0]
    rest = [("status", f"{r['status']} · {r['COUNT']} rows · {r['Npeople']} people")]
    rest += [("evidence" if i == 0 else "", x) for i, x in enumerate(ev or ["none"])]
    if copies is not None:
        rest.append(("copies to", f"{copies} test row{'s' if copies != 1 else ''}" if copies else "no test rows"))
    rest.append(("", f"[{left} left in this pass, this one included]"))
    return out + lines(rest)

"""The /update-posneg review, for ../_shared/review.py: pos_text_mapping.tsv against kanta.learn.posneg's tally.

Short columns: OMOP, TEXT, IS_POS, DECIDED, DESC, COUNT, Npeople, NOTES. Views besides m, h, t, d:
  dec   the evidence: decided rows (DECIDED 1, or answered in d) with OMOP, TEXT, IS_POS, DESC, COUNT
  cand  what is left to review: tally keys not in the table (status 'new') and table rows with DECIDED 0
        ('undecided'), not answered in d or passed (p) yet; COUNT/Npeople from the tally when it has the key. Test keys whose text
        has a '*' row (table or d) are left out: the '*' row decides them.
  moves a concept whose new texts look like those an old concept lost (the mapping moved the tests): OMOP, old_omop,
        shared (texts), match (share of the rows that agree). From h and t alone, so it stays the same during a
        review and after the write
  moved the entries of cand on such a concept with a decision on the old one: the value to take over is `carry`
Macros (regex, for similar texts): norm(x) lowercase with only letters/digits/+ kept; words(x) its pos/neg words
(e.g. 'negat' or 'neg,pos'); template(x) norm(x) with every pos/neg word replaced by '#' ("Tulos: NEG" and
"tulos POS" -> 'tulos#'); analyte(x) and nomethod(x) a concept name's part before '[', and without ' by <method>';
start(x) its first 40 letters/digits, lowercase (lab reports that share their opening
sentence but differ in appended fields); plus(x) its '+' grades (e.g. '++', '1+', '(+)'). Order by CAST(COUNT AS BIGINT).
An answer is 0, 1 or NA (or pass, handled by review.py). The review's fixed queries: TODO, NEXT (passes "move": one
group per moved concept; "one:<OMOP>": that group's entries one at a time; "any": the '*' entries; "test": the
test-specific ones), WRITE, REPORT, PRUNE (the rows a soft or hard prune would drop).
"""
import re
import textwrap
from pathlib import Path

from kanta import config

TABLE_FILE = config.POS_TEXT_MAP_FILE
TALLY_NAME = "pos_text_tally.tsv"
WORK = config.TMP_ROOT / "review" / "posneg"  # answers and batches, outside the repo
FULL = {"OMOP": "harmonization_omop::OMOP_ID", "TEXT": "MEASUREMENT_FREE_TEXT", "IS_POS": "extracted::IS_POS"}
TABLE_COLS = ["OMOP", "TEXT", "IS_POS", "DECIDED", "DESC", "COUNT", "Npeople", "NOTES"]
KEY = ["OMOP", "TEXT"]
DEC_COLS = ["OMOP", "TEXT", "IS_POS", "NOTES"]
NA = "NA"  # what an empty value is written as
ESCAPECHAR = None

# the pos/neg word forms, from a word start: not post…, not gram-positiivinen; glued text keeps only the form (negathpv -> negat)
MOVE_TEXTS, MOVE_MATCH = 3, 0.8  # a move: at least this many shared texts, and this share of their rows agreeing
START = 40  # characters of normalised text compared by start(x): lab reports that share their opening sentence
POSNEG_WORD = r"\b(negatiivi[a-zåäö]*|negativ[a-z]*|negat|neg|positiivi[a-zåäö]*|positiv[a-z]*|posit|pos\b)"
MACROS = [
    "CREATE MACRO norm(x) AS regexp_replace(lower(x), '[^0-9a-zåäö+]', '', 'g')",
    f"CREATE MACRO words(x) AS array_to_string(list_sort(list_distinct(regexp_extract_all(lower(x), '{POSNEG_WORD}'))), ',')",
    f"CREATE MACRO template(x) AS regexp_replace(regexp_replace(lower(x), '{POSNEG_WORD}', '#', 'g'), '[^0-9a-zåäö+#]', '', 'g')",
    f"CREATE MACRO start(x) AS left(regexp_replace(lower(x), '[^0-9a-zåäö]', '', 'g'), {START})",
    r"CREATE MACRO plus(x) AS array_to_string(list_sort(list_distinct(regexp_extract_all(x, '\(?[0-9]?\s?\+{1,4}\)?'))), ',')",
    "CREATE MACRO analyte(x) AS lower(trim(split_part(x, '[', 1)))",
    "CREATE MACRO nomethod(x) AS lower(trim(split_part(x, ' by ', 1)))",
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
    f"""CREATE VIEW moves AS
WITH fresh AS (
  SELECT OMOP, TEXT, CAST(COUNT AS BIGINT) n FROM t
  WHERE OMOP<>'*' AND TEXT NOT IN (SELECT TEXT FROM h WHERE OMOP='*')
    AND NOT EXISTS (SELECT 1 FROM h WHERE h.OMOP=t.OMOP AND h.TEXT=t.TEXT)),
lost AS (
  SELECT h.OMOP old_omop, h.TEXT, CAST(h.COUNT AS BIGINT) - coalesce(CAST(t.COUNT AS BIGINT), 0) n
  FROM h LEFT JOIN t USING (OMOP, TEXT) WHERE h.OMOP<>'*' AND h.DECIDED='1')
SELECT f.OMOP, l.old_omop, count(*) shared, sum(least(f.n, l.n)) / sum(greatest(f.n, l.n)) "match"
FROM fresh f JOIN lost l ON l.TEXT=f.TEXT AND l.n>0
GROUP BY f.OMOP, l.old_omop HAVING count(*)>={MOVE_TEXTS} AND "match">={MOVE_MATCH}
QUALIFY row_number() OVER (PARTITION BY f.OMOP ORDER BY "match" DESC, l.old_omop)=1""",
    """CREATE VIEW moved AS
SELECT c.*, o.IS_POS carry, v.old_omop, o."DESC" old_desc, o.old_rows, v.shared, v."match"
FROM cand c JOIN moves v USING (OMOP)
JOIN (SELECT dec.*, h.COUNT old_rows FROM dec JOIN h USING (OMOP, TEXT)) o ON o.OMOP=v.old_omop AND o.TEXT=c.TEXT
WHERE c.status='new'""",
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


def move_card(r: dict, con, args, box, lines) -> list[str]:
    """A moved concept as one question: old and new concept boxed, then why it looks like a move and what each value
    would be carried over to."""
    out = box([("MOVE", f"{r['old_omop']}   {r['old_desc']}"), ("->", f"{r['OMOP']}   {r['DESC']}")], args.propose, args.why)
    group = con.execute("SELECT TEXT, carry, CAST(COUNT AS BIGINT) n, CAST(old_rows AS BIGINT) was FROM moved "
                        "WHERE OMOP=$1 ORDER BY n DESC, TEXT", [r["OMOP"]]).fetchall()
    same_name = con.execute("SELECT nomethod($1)=nomethod($2)", [r["old_desc"], r["DESC"]]).fetchone()[0]
    both, differ = con.execute(
        "SELECT count(*), count(*) FILTER (WHERE a.IS_POS<>b.IS_POS) FROM h a JOIN h b USING (TEXT) "
        "WHERE a.OMOP=$1 AND b.OMOP=$2 AND a.DECIDED='1' AND b.DECIDED='1'", [r["old_omop"], r["OMOP"]]).fetchone()
    rest = [("INFO", "looks like the same tests under a new concept;"),
            ("", "the previous decisions probably still hold"),
            ("rows", f"{sum(g[3] for g in group):,} on the old concept before, {sum(g[2] for g in group):,} on the new "
                     f"one now ({r['shared']} shared texts)"),
            ("names", "same, only the method differs" if same_name else "DIFFERENT: check they mean the same")]
    if both:
        rest.append(("agrees", f"{both} text{'s' if both != 1 else ''} already decided on both concepts, "
                               + (f"{differ} with ANOTHER value" if differ else "all with the same value")))
    for value in ("1", "0", "NA"):
        texts = [g for g in group if g[1] == value]
        if texts:
            rest.append((f"-> {value}", f"{len(texts)} text{'s' if len(texts) != 1 else ''}, "
                                        f"{sum(g[2] for g in texts):,} rows"))
            rest += [("", x) for x in textwrap.wrap(" · ".join(g[0].replace(" ", "\xa0") for g in texts), 90,
                                                    break_long_words=False, break_on_hyphens=False)]
    never = con.execute("SELECT count(*), coalesce(sum(CAST(COUNT AS BIGINT)), 0) FROM cand c WHERE OMOP=$1 AND NOT "
                        "EXISTS (SELECT 1 FROM moved v WHERE v.OMOP=c.OMOP AND v.TEXT=c.TEXT)", [r["OMOP"]]).fetchone()
    if never[0]:
        rest.append(("not here", f"{never[0]} more on this concept ({never[1]:,} rows): asked one by one later"))
    left = con.sql("SELECT count(DISTINCT OMOP) FROM moved").fetchone()[0]
    rest.append(("", f"[{left} move{'s' if left != 1 else ''} left, this one included]"))
    return [x.replace("\xa0", " ") for x in out + lines(rest)]


def card(r: dict, con, args, box, lines) -> list[str]:
    """TEXT and OMOP boxed, the proposal under the box, then status, evidence, copies and the entries left."""
    if "carry" in r:
        return move_card(r, con, args, box, lines)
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
        for col, label in (("same_text", "same text on other tests"), ("same_analyte", "same text, same analyte"),
                           ("same_test", "same test")):
            if has(r.get(col, "")):
                ev.append(f"{label}:  {r[col]}")
        if r.get("grade", "") not in ("", "NA") and has(r.get("same_grade", "")):
            ev.append(f"same grade '{r['grade']}':  {r['same_grade']}")
        copies = None
    scope = f"{'OMOP=' if any_test else 'OMOP<>'}'*'"
    left = con.sql(f"SELECT count(*) FROM cand WHERE {scope}").fetchone()[0]
    passed = con.sql(f"SELECT count(*) FROM p WHERE {scope}").fetchone()[0]
    rest = [("INFO", r["info"])] if has(r.get("info", "")) else []
    rest.append(("status", f"{r['status']} · {r['COUNT']} rows · {r['Npeople']} people"))
    rest += [("evidence" if i == 0 else "", x) for i, x in enumerate(ev or ["none"])]
    if copies is not None:
        rest.append(("copies to", f"{copies} test row{'s' if copies != 1 else ''}" if copies else "no test rows"))
    rest.append(("", f"[{left} left in this pass, this one included" + (f"; {passed} passed" if passed else "") + "]"))
    return out + lines(rest)


_COUNTS = ("'1:'||count(*) FILTER (WHERE IS_POS='1')||' 0:'||count(*) FILTER (WHERE IS_POS='0')||' NA:'||"
           "count(*) FILTER (WHERE IS_POS='NA')")
_KIND = "CASE WHEN OMOP='*' THEN 'any test' ELSE 'test' END kind"
_NEW_AUTO = """FROM t JOIN dec s ON s.OMOP='*' AND s.TEXT=t.TEXT
WHERE t.OMOP<>'*' AND NOT EXISTS (SELECT 1 FROM m WHERE m.OMOP=t.OMOP AND m.TEXT=t.TEXT)"""

TODO = [
    ("concepts that look moved: their decisions can be carried over, one question each (the move pass)",
     """SELECT old_omop, any_value(old_desc) old_name, OMOP "new", any_value("DESC") new_name, count(*) texts,
       CAST(sum(CAST(COUNT AS BIGINT)) AS BIGINT) n_rows, round(any_value("match"), 2) "match" FROM moved
GROUP BY old_omop, OMOP ORDER BY n_rows DESC"""),
    ("to review, per pass and status", f"SELECT {_KIND}, status, count(*) n FROM cand GROUP BY ALL ORDER BY ALL"),
    ("test rows out of sync with their '*' row (the write step sets them to the '*' values; expect none)",
     """SELECT x.OMOP, x.TEXT, x.IS_POS, x.DECIDED, s.IS_POS star, s.DECIDED star_decided
FROM m x JOIN m s ON s.TEXT=x.TEXT AND s.OMOP='*'
WHERE x.OMOP<>'*' AND (x.IS_POS<>s.IS_POS OR x.DECIDED<>s.DECIDED)"""),
    ("new test keys of decided '*' texts: they take the '*' value when written, without a question",
     f"SELECT count(*) n, coalesce(sum(CAST(t.COUNT AS BIGINT)), 0) n_rows {_NEW_AUTO}"),
]

_TEST = f"""SELECT c.OMOP, c."DESC", c.TEXT, c.COUNT, c.Npeople, c.status,
  CASE WHEN c.status<>'new' THEN ''
       WHEN o.TEXT IS NOT NULL THEN 'concept moved; the previous decision probably still holds: '||o.IS_POS||' on '||v.old_omop
       WHEN v.old_omop IS NOT NULL THEN 'concept moved from '||v.old_omop||'; this text was never decided there'
       WHEN c.OMOP NOT IN (SELECT OMOP FROM h) THEN 'new concept: the table had nothing on it'
       ELSE 'new text on a concept already in the table' END info,
  (SELECT {_COUNTS} FROM dec WHERE TEXT=c.TEXT AND OMOP NOT IN ('*', c.OMOP)) same_text,
  (SELECT string_agg(x.OMOP||' '||x."DESC"||' = '||x.IS_POS, '; ') FROM (SELECT * FROM dec WHERE TEXT=c.TEXT
     AND OMOP NOT IN ('*', c.OMOP) AND analyte("DESC")=analyte(c."DESC") AND c."DESC" NOT IN ('', 'NA')
     ORDER BY CAST(COUNT AS BIGINT) DESC, OMOP LIMIT 3) x) same_analyte,
  plus(c.TEXT) grade,
  (SELECT {_COUNTS} FROM dec WHERE OMOP=c.OMOP AND TEXT<>c.TEXT
          AND plus(TEXT)=plus(c.TEXT) AND plus(c.TEXT)<>'') same_grade,
  (SELECT string_agg('"'||x.TEXT||'"='||x.IS_POS, ' ') FROM (SELECT * FROM dec WHERE OMOP=c.OMOP AND TEXT<>c.TEXT
     ORDER BY CAST(COUNT AS BIGINT) DESC LIMIT 6) x) same_test
FROM cand c LEFT JOIN moves v USING (OMOP) LEFT JOIN dec o ON o.OMOP=v.old_omop AND o.TEXT=c.TEXT
WHERE c.OMOP<>'*' {{only}}
ORDER BY CAST(c.COUNT AS BIGINT) DESC, c.OMOP, c.TEXT LIMIT 1"""

NEXT = {
    "move": """SELECT * FROM moved WHERE OMOP=(SELECT OMOP FROM moved GROUP BY OMOP
  ORDER BY sum(CAST(COUNT AS BIGINT)) DESC, OMOP LIMIT 1)
ORDER BY CAST(COUNT AS BIGINT) DESC, TEXT""",
    "one": _TEST.format(only="AND c.OMOP=getvariable('only_key') AND c.TEXT IN (SELECT TEXT FROM moved WHERE OMOP=c.OMOP)"),
    "any": f"""SELECT c.OMOP, c.TEXT, c.COUNT, c.Npeople, c.status,
  (SELECT string_agg('"'||x.TEXT||'"='||x.IS_POS, ' ') FROM (SELECT * FROM dec WHERE OMOP='*'
     AND norm(TEXT)=norm(c.TEXT) AND TEXT<>c.TEXT LIMIT 4) x) same_norm,
  (SELECT string_agg('"'||x.TEXT||'"='||x.IS_POS, ' ') FROM (SELECT * FROM dec WHERE OMOP='*'
     AND template(TEXT)=template(c.TEXT) AND norm(TEXT)<>norm(c.TEXT)
     ORDER BY CAST(COUNT AS BIGINT) DESC LIMIT 4) x) same_template,
  (SELECT {_COUNTS} FROM dec WHERE OMOP='*'
     AND start(TEXT)=start(c.TEXT) AND template(TEXT)<>template(c.TEXT) HAVING count(*)>0) same_start,
  words(c.TEXT) words,
  (SELECT {_COUNTS} FROM dec WHERE OMOP='*' AND words(TEXT)=words(c.TEXT) AND words(c.TEXT)<>'') same_words,
  (SELECT string_agg(x.OMOP||'='||x.IS_POS, ' ') FROM m x WHERE x.TEXT=c.TEXT AND x.OMOP<>'*') test_rows
FROM cand c WHERE c.OMOP='*'
ORDER BY CAST(c.COUNT AS BIGINT) DESC, c.TEXT LIMIT 1""",
    "test": _TEST.format(only=""),
}

# The table written back: its rows with counts refreshed from the tally (old counts kept for keys not in it: they were
# >= 5 people when written) and the answers applied (value, DECIDED 1, notes when given); the answered new keys; the
# new test keys of decided '*' texts; then each '*' row's value and DECIDED copied to the test rows of its text.
# With no answers and the table's own counts as the tally it rebuilds the table byte for byte (tests/test_review.py).
WRITE = """WITH base AS (
  SELECT m.OMOP, m.TEXT, coalesce(d.IS_POS, m.IS_POS) IS_POS,
         CASE WHEN d.TEXT IS NULL THEN m.DECIDED ELSE '1' END DECIDED, m."DESC",
         coalesce(t.COUNT, m.COUNT) COUNT, coalesce(t.Npeople, m.Npeople) Npeople,
         coalesce(nullif(d.NOTES, ''), m.NOTES) NOTES
  FROM m LEFT JOIN t USING (OMOP, TEXT) LEFT JOIN d USING (OMOP, TEXT)),
added AS (
  SELECT d.OMOP, d.TEXT, d.IS_POS, '1' DECIDED, t."DESC", t.COUNT, t.Npeople, coalesce(nullif(d.NOTES, ''), 'NA') NOTES
  FROM d JOIN t USING (OMOP, TEXT)
  WHERE NOT EXISTS (SELECT 1 FROM m WHERE m.OMOP=d.OMOP AND m.TEXT=d.TEXT)),
star AS (SELECT TEXT, IS_POS, DECIDED FROM base WHERE OMOP='*'
         UNION ALL SELECT TEXT, IS_POS, DECIDED FROM added WHERE OMOP='*'),
auto AS (
  SELECT t.OMOP, t.TEXT, NULL IS_POS, NULL DECIDED, t."DESC", t.COUNT, t.Npeople, 'NA' NOTES FROM t
  WHERE t.OMOP<>'*' AND t.TEXT IN (SELECT TEXT FROM star WHERE DECIDED='1')
    AND NOT EXISTS (SELECT 1 FROM m WHERE m.OMOP=t.OMOP AND m.TEXT=t.TEXT)
    AND NOT EXISTS (SELECT 1 FROM d WHERE d.OMOP=t.OMOP AND d.TEXT=t.TEXT)),
rows AS (SELECT * FROM base UNION ALL SELECT * FROM added UNION ALL SELECT * FROM auto)
SELECT r.OMOP, r.TEXT,
       CASE WHEN r.OMOP<>'*' AND s.TEXT IS NOT NULL THEN s.IS_POS ELSE r.IS_POS END IS_POS,
       CASE WHEN r.OMOP<>'*' AND s.TEXT IS NOT NULL THEN s.DECIDED ELSE r.DECIDED END DECIDED,
       r."DESC", r.COUNT, r.Npeople, r.NOTES
FROM rows r LEFT JOIN star s ON s.TEXT=r.TEXT AND r.OMOP<>'*'
ORDER BY CAST(r.COUNT AS BIGINT) DESC, r.OMOP, r.TEXT"""

# The rows a prune would drop (review.py --prune), each with a kind: 'only here' = a decision no row that stays has
# (same text, same value), dropped only when the user says so; 'copied' = one that does; 'undecided' = no decision.
# soft: test rows of a concept gone from the harmonisation table (the engine can't assign it any more); hard: every row
# whose key isn't in the tally, which must be the final release run's.
_CONCEPTS = (f"(SELECT concept_id FROM read_csv('{config.HARMONISATION_TABLE_FILE}', delim='\t', header=true, "
             "all_varchar=true, quote=''))")
_PRUNE = """WITH x AS (SELECT m.*, {gone} gone FROM m),
r AS (SELECT CASE WHEN DECIDED<>'1' THEN 'undecided'
                  WHEN EXISTS (SELECT 1 FROM x s WHERE NOT s.gone AND s.TEXT=x.TEXT AND s.IS_POS=x.IS_POS
                               AND s.DECIDED='1') THEN 'copied' ELSE 'only here' END kind, * EXCLUDE (gone)
      FROM x WHERE gone)
SELECT * FROM r ORDER BY list_position(['only here', 'copied', 'undecided'], kind), CAST(COUNT AS BIGINT) DESC, OMOP, TEXT"""
PRUNE = {
    "soft": _PRUNE.format(gone=f"(OMOP<>'*' AND OMOP NOT IN {_CONCEPTS})"),
    "hard": _PRUNE.format(gone="NOT EXISTS (SELECT 1 FROM t WHERE t.OMOP=m.OMOP AND t.TEXT=m.TEXT)"),
}

# m (the written table) against h (the table at HEAD); review.py adds the lost-rows check
REPORT = [
    ("added, per pass and value", f"""SELECT {_KIND}, IS_POS, count(*) added FROM m
WHERE NOT EXISTS (SELECT 1 FROM h WHERE h.OMOP=m.OMOP AND h.TEXT=m.TEXT) GROUP BY ALL ORDER BY ALL"""),
    ("of these, on a moved concept: with the old concept's value (carried over), or another one",
     """SELECT v.old_omop, m.OMOP "new", count(*) FILTER (WHERE m.IS_POS=o.IS_POS) carried_over,
       count(*) FILTER (WHERE m.IS_POS<>o.IS_POS) another_value
FROM m JOIN moves v USING (OMOP) JOIN h o ON o.OMOP=v.old_omop AND o.TEXT=m.TEXT AND o.DECIDED='1'
WHERE NOT EXISTS (SELECT 1 FROM h WHERE h.OMOP=m.OMOP AND h.TEXT=m.TEXT) GROUP BY ALL ORDER BY carried_over DESC"""),
    ("IS_POS or DECIDED changed", """SELECT h.IS_POS was, m.IS_POS now, h.DECIDED was_decided, m.DECIDED now_decided,
       count(*) n
FROM m JOIN h USING (OMOP, TEXT) WHERE m.IS_POS<>h.IS_POS OR m.DECIDED<>h.DECIDED GROUP BY ALL ORDER BY ALL"""),
    ("counts refreshed, notes changed", """SELECT count(*) FILTER (WHERE m.COUNT<>h.COUNT) counts_refreshed,
       count(*) FILTER (WHERE m.NOTES<>h.NOTES) notes_changed
FROM m JOIN h USING (OMOP, TEXT)"""),
    ("rows per DECIDED", f"SELECT {_KIND}, DECIDED, count(*) n FROM m GROUP BY ALL ORDER BY ALL"),
]

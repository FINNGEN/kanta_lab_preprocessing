"""The /update-posneg review, for ../_shared/review.py: pos_text_mapping.tsv merged with kanta.learn.posneg's tally.

The table is one row per free text, with the counts of the last run. Texts under FLOOR rows don't exist here: the runner
leaves them out of the tally and the table as it reads them. Short columns: TEXT, IS_POS, DECIDED,
TESTS, COUNT, Npeople, NOTES. Views besides m (the table), h (the table at HEAD), t (the tally), d (the answers), p (the
passes):
  dec     the evidence: decided texts (DECIDED 1, or answered in d) with TEXT, IS_POS, COUNT, gone ones included
  gone    decided texts of the table that aren't in the tally
  pairs   an undecided text of the tally that looks like a gone one (a changed spelling or masking): TEXT, gone, carry
          (the gone text's value), old_rows, sim (0-1), grp (pairs with the same change of characters)
  auto    undecided texts equal to decided ones but for capitals, spaces and . , : ; when those agree: TEXT, IS_POS,
          same_as. They take the value at --write, without a question
  open    texts of the tally with no decision yet: not in the table or DECIDED 0, not answered, not in auto
  cand    open, without the passed ones: what is left to review
  prop    the value proposed for each text of `asked` (cand without the changed ones), from the first level with similar
          decided texts (LEVELS): TEXT, propose ("?" when they disagree or there are none), why, clear (1: they all agree,
          and it can be asked with others on one screen)
  odd     decided texts of the table that most of their similar texts disagree with: TEXT, was, carry, why. Not those
          answered or passed, nor with a note that starts with "kept"
Macros (regex, for similar texts): same(x) the key of auto; norm(x) lowercase with only letters/digits/+ kept (it drops
"-" and "/": evidence only, "+/-" isn't "+"); words(x) its pos/neg words (e.g. 'negat' or 'neg,pos'); template(x)
norm(x) with every pos/neg word replaced by '#' ("Tulos: NEG" and "tulos POS" -> 'tulos#'); start(x) its first 40
letters/digits, lowercase (lab reports that share their opening sentence but differ in appended fields); plus(x) its
'+' grades (e.g. '++', '1+', '(+)'; '±' for "+/-" and "+-"). An answer is 0, 1 or NA (or pass, handled by review.py). The
review's fixed queries: TODO, NEXT (passes "changed": the pairs of one change as a group; "one:<grp>": that group's
texts one at a time; "clear": the other texts with a clear proposal, a screen at a time; "text": the other texts one at a
time; "odd"), PREVIEW, WRITE, REPORT, and SIZE (is the tally from a partial run?).
"""
import re
import textwrap
from difflib import SequenceMatcher
from pathlib import Path

from kanta import config

TABLE_FILE = config.POS_TEXT_MAP_FILE
TALLY_NAME = "pos_text_tally.tsv"
WORK = config.TMP_ROOT / "review" / "posneg"  # answers and batches, outside the repo
FULL = {"TEXT": "MEASUREMENT_FREE_TEXT", "IS_POS": "extracted::IS_POS"}
TABLE_COLS = ["TEXT", "IS_POS", "DECIDED", "TESTS", "COUNT", "Npeople", "NOTES"]
KEY = ["TEXT"]
DEC_COLS = ["TEXT", "IS_POS", "NOTES"]
NA = "NA"  # what an empty value is written as
ESCAPECHAR = None

FLOOR = config.POS_TEXT_MIN_RECORDS  # rows a text needs, in the tally and in the table
MAX_FALL = 0.05  # a tally with this much fewer rows, or without this share of the decided texts, needs the user's word
PAIR_LENGTH, PAIR_SIM = 15, 0.7  # a changed text: at least this long, and this share of its characters unchanged
START = 40  # characters of normalised text compared by start(x): lab reports that share their opening sentence
# the pos/neg word forms, from a word start: not post…, not gram-positiivinen; glued text keeps only the form (negathpv -> negat)
POSNEG_WORD = r"\b(negatiivi[a-zåäö]*|negativ[a-z]*|negat|neg|positiivi[a-zåäö]*|positiv[a-z]*|posit|pos\b)"
_INCONCLUSIVE = r"\+\s*/?\s*-|-\s*/?\s*\+"  # +/-, +-, -/+
_OFFSET = r"[+-][0-9]{2}:[0-9]{2}"  # a time zone: no grade
_GRADE = r"\(?[0-9]?\s?\+{1,4}\)?|±"
MACROS = [
    f"CREATE MACRO clean(x) AS regexp_replace(regexp_replace(x, '{_OFFSET}', '', 'g'), '{_INCONCLUSIVE}', '±', 'g')",
    r"CREATE MACRO same(x) AS regexp_replace(lower(x), '[\s.,:;]', '', 'g')",
    "CREATE MACRO norm(x) AS regexp_replace(lower(x), '[^0-9a-zåäö+]', '', 'g')",
    f"CREATE MACRO words(x) AS array_to_string(list_sort(list_distinct(regexp_extract_all(lower(x), '{POSNEG_WORD}'))), ',')",
    f"CREATE MACRO template(x) AS regexp_replace(regexp_replace(lower(x), '{POSNEG_WORD}', '#', 'g'), '[^0-9a-zåäö+#]', '', 'g')",
    f"CREATE MACRO start(x) AS left(regexp_replace(lower(x), '[^0-9a-zåäö]', '', 'g'), {START})",
    f"CREATE MACRO plus(x) AS array_to_string(list_sort(list_distinct(list_transform(regexp_extract_all(clean(x), '{_GRADE}'), lambda s: trim(s)))), ',')",
    # "Resultat: ++" -> 'resultat:#': the same label with another grade ("+/-" stays '±'); chars: "+1" is "1+"
    f"CREATE MACRO label(x) AS regexp_replace(regexp_replace(lower(clean(x)), "
    f"'{_GRADE.removesuffix('|±')}', '#', 'g'), '\\s', '', 'g')",
    "CREATE MACRO chars(x) AS array_to_string(list_sort(string_split(same(x), '')), '')",
    # every pos, neg (anywhere, as the tally finds them: "TULOS_NEG_") and grade, in order: a changed text has the same
    f"CREATE MACRO signs(x) AS array_to_string(list_transform(regexp_extract_all(clean(lower(x)), "
    f"'neg|pos|{_GRADE}'), lambda s: trim(s)), ' ')",
    "CREATE MACRO n(x) AS coalesce(try_cast(x AS BIGINT), 0)",
]


def change_of(old: str, new: str) -> str:
    """What changed between two texts, e.g. "'ä' -> 'a'": the replaced pieces, each once."""
    ops = SequenceMatcher(None, old, new, autojunk=False).get_opcodes()
    return "; ".join(sorted({f"{old[a:b]!r} -> {new[c:d]!r}" for op, a, b, c, d in ops if op != "equal"}))


def prepare(con):
    """The table `pairs`: texts nearly identical, or the same but for capitals and punctuation at any length (asked only
    when the decided ones disagree: else in auto). A text already in the table next to the gone one, in the same run, is
    no change of it, unless the gone one was kept (NA counts); nor is one that no gone text has as its closest. From the table and the tally alone, so it stays the same
    during a review and after the write (a gone text whose pair isn't answered stays in the table)."""
    rows = con.execute(f"""WITH g AS MATERIALIZED (SELECT TEXT, IS_POS, COUNT, signs(TEXT) s, same(TEXT) k FROM m
  WHERE DECIDED='1' AND TEXT NOT IN (SELECT TEXT FROM t) AND TEXT NOT IN (SELECT TEXT FROM fell)),
u AS MATERIALIZED (SELECT TEXT, COUNT, signs(TEXT) s, same(TEXT) k, TEXT NOT IN (SELECT TEXT FROM m) fresh
  FROM t WHERE TEXT NOT IN (SELECT TEXT FROM m WHERE DECIDED='1')),
x AS (SELECT u.TEXT, g.TEXT gone, g.IS_POS carry, g.COUNT old_rows, abs(n(u.COUNT)-n(g.COUNT)) dist,
             CASE WHEN u.k=g.k THEN 1
                  ELSE 1 - levenshtein(lower(u.TEXT), lower(g.TEXT)) / greatest(length(u.TEXT), length(g.TEXT)) END sim
      FROM u JOIN g ON (u.k=g.k AND g.k<>'') OR (u.s=g.s AND (g.COUNT='NA' OR u.fresh)
        AND least(length(u.TEXT), length(g.TEXT)) >= greatest({PAIR_LENGTH}, {PAIR_SIM} * greatest(length(u.TEXT), length(g.TEXT)))))
, y AS (SELECT *, sim=max(sim) OVER (PARTITION BY gone) closest FROM x WHERE sim>={PAIR_SIM})
SELECT TEXT, gone, carry, old_rows, sim, row_number() OVER (PARTITION BY TEXT ORDER BY sim DESC, dist, gone) best
FROM y WHERE TEXT IN (SELECT TEXT FROM y WHERE closest) ORDER BY TEXT, best""").fetchall()
    changes = [change_of(r[1], r[0]) if r[5] == 1 else "" for r in rows]
    ids = {c: str(i) for i, c in enumerate(sorted(set(changes) - {""}), 1)}
    con.execute("CREATE TABLE pairs (TEXT VARCHAR, gone VARCHAR, carry VARCHAR, old_rows VARCHAR, sim DOUBLE, "
                "best BIGINT, change VARCHAR, grp VARCHAR)")
    if rows:
        con.executemany("INSERT INTO pairs VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        [(*r, c, ids.get(c, "")) for r, c in zip(rows, changes)])


# Similar decided texts, the strongest evidence first; the first level that has any decides
LEVELS = {1: "same text", 2: "same template", 3: "written alike", 4: "same start", 5: "same template, opposite word"}
SCREEN = 1500  # characters of the texts on one screen: with the box it must fit in a question (QUESTION in review.py)
SCREEN_WIDTH, SCREEN_LINES = 90, 3  # of each text there
_LENGTH = f"(least(length(TEXT), {SCREEN_WIDTH * SCREEN_LINES}) + length(why) + 90)"  # what a text takes there, about
_FITS = f"QUALIFY sum({_LENGTH}) OVER (ORDER BY n(COUNT) DESC, TEXT)<={SCREEN} OR row_number() OVER (ORDER BY n(COUNT) DESC, TEXT)=1"


def votes(subject: str, every_level: bool = False) -> str:
    """The query of the decided texts similar to each text of `subject`, of its first level that
    has any (or of every level): TEXT, lvl, v (the value it speaks for), src, n.
    Levels 4 and 5 only for a text with a single result: one of several can differ behind the same start."""
    cols = ("TEXT, same(TEXT) k, words(TEXT) w, template(TEXT) tpl, start(TEXT) st, plus(TEXT) g, label(TEXT) lab, "
            "chars(TEXT) ch, signs(TEXT) sg")
    return f"""WITH s AS MATERIALIZED (SELECT {cols} FROM {subject}),
x AS MATERIALIZED (SELECT {cols}, IS_POS, n(COUNT) n FROM dec),
j AS (SELECT s.TEXT, x.TEXT src, x.n, x.IS_POS,
  CASE WHEN s.k=x.k THEN CASE WHEN s.k<>'' THEN 1 END
       WHEN s.tpl=x.tpl AND s.w=x.w AND s.w<>'' THEN 2
       WHEN s.g<>'' AND x.g<>'' AND (s.lab=x.lab OR s.ch=x.ch) THEN 3
       WHEN s.st=x.st AND length(s.st)>=20 AND s.sg=x.sg AND s.sg<>'' AND s.sg NOT LIKE '% %' THEN 4
       WHEN s.tpl=x.tpl AND s.sg IN ('neg','pos') AND x.sg IN ('neg','pos') AND s.sg<>x.sg THEN 5 END lvl
  FROM s JOIN x ON s.TEXT<>x.TEXT)
SELECT TEXT, lvl, CASE WHEN lvl=5 AND IS_POS='0' THEN '1' WHEN lvl=5 AND IS_POS='1' THEN '0' ELSE IS_POS END v, src, n, IS_POS src_v
FROM j WHERE lvl IS NOT NULL""" + ("" if every_level else " QUALIFY lvl=min(lvl) OVER (PARTITION BY TEXT)")


_LEVEL = "CASE lvl " + " ".join(f"WHEN {i} THEN '{name}'" for i, name in LEVELS.items()) + " END"
_TALLY_OF = "'1:'||count(*) FILTER (WHERE v='1')||' 0:'||count(*) FILTER (WHERE v='0')||' NA:'||count(*) FILTER (WHERE v='NA')"

VIEWS = [
    """CREATE VIEW dec AS
SELECT TEXT, IS_POS, COUNT FROM m WHERE DECIDED='1' AND TEXT NOT IN (SELECT TEXT FROM d)
UNION ALL
SELECT d.TEXT, d.IS_POS, coalesce(t.COUNT, m.COUNT, '0') FROM d LEFT JOIN m USING (TEXT) LEFT JOIN t USING (TEXT)""",
    "CREATE VIEW gone AS SELECT * FROM m WHERE DECIDED='1' AND TEXT NOT IN (SELECT TEXT FROM t) "
    "AND TEXT NOT IN (SELECT TEXT FROM fell)",
    """CREATE VIEW todo AS
SELECT t.*, CASE WHEN h.TEXT IS NULL THEN 'new' ELSE 'undecided before' END status FROM t LEFT JOIN h USING (TEXT)
WHERE t.TEXT NOT IN (SELECT TEXT FROM m WHERE DECIDED='1') AND t.TEXT NOT IN (SELECT TEXT FROM d)""",
    """CREATE VIEW auto AS
SELECT o.TEXT, any_value(x.IS_POS) IS_POS, arg_max(x.TEXT, n(x.COUNT)) AS same_as
FROM todo o JOIN dec x ON same(x.TEXT)=same(o.TEXT) WHERE same(o.TEXT)<>''
GROUP BY o.TEXT HAVING count(DISTINCT x.IS_POS)=1""",
    "CREATE VIEW open AS SELECT * FROM todo WHERE TEXT NOT IN (SELECT TEXT FROM auto)",
    "CREATE VIEW cand AS SELECT * FROM open WHERE TEXT NOT IN (SELECT TEXT FROM p)",
    # a gone text stays while a text that looks like it has no answer
    "CREATE VIEW kept AS SELECT * FROM gone WHERE TEXT IN (SELECT gone FROM pairs JOIN open USING (TEXT))",
    "CREATE VIEW changed AS SELECT c.*, x.* EXCLUDE (TEXT, best), "
    "(SELECT string_agg('\"'||o.gone||'\"='||o.carry, ' ') FROM (SELECT gone, carry FROM pairs WHERE pairs.TEXT=c.TEXT "
    "UNION SELECT TEXT, IS_POS FROM dec WHERE same(dec.TEXT)=same(c.TEXT)) o WHERE o.carry<>x.carry) AS mixed "
    "FROM cand c JOIN pairs x USING (TEXT) WHERE x.best=1",
    "CREATE VIEW asked AS SELECT * FROM cand WHERE TEXT NOT IN (SELECT TEXT FROM changed)",
    f"""CREATE VIEW prop AS SELECT a.TEXT, CASE WHEN g.TEXT IS NOT NULL AND coalesce(e.v, 'NA')='NA' THEN 'NA' WHEN g.TEXT IS NULL THEN coalesce(e.v, '?') ELSE '?' END propose,
  CASE WHEN g.TEXT IS NOT NULL AND coalesce(e.v, 'NA')='NA' THEN g.what ELSE coalesce(e.why, 'no similar text decided before'||coalesce('; gone from the data: '||z.was, '')) END why,
  CASE WHEN propose<>'?' THEN '1' ELSE '0' END clear
FROM asked a LEFT JOIN (SELECT TEXT, CASE WHEN plus(TEXT) LIKE '%±%' THEN 'inconclusive (+/-)' ELSE 'a time offset, no result' END what
  FROM asked WHERE plus(TEXT) LIKE '%±%' OR regexp_full_match(trim(TEXT), '{_OFFSET}')) g USING (TEXT)
LEFT JOIN (SELECT TEXT, CASE WHEN count(DISTINCT v)=1 THEN any_value(v) ELSE '?' END v,
    any_value({_LEVEL})||CASE WHEN count(DISTINCT v)=1 THEN ': "'||left(arg_max(src, n), 60)||'" = '||arg_max(src_v, n)||' ('||format('{{:,}}', max(n))||' rows)'
      ||CASE WHEN count(*)>1 THEN ' and '||(count(*)-1)||' more' ELSE '' END ELSE ', MIXED  '||{_TALLY_OF} END why
  FROM ({votes('asked')}) GROUP BY TEXT) e USING (TEXT)
LEFT JOIN (SELECT TEXT, '"'||left(arg_max(gone_text, sim), 60)||'" = '||arg_max(v, sim)||' ('||arg_max(n_rows, sim)||' rows)' was
  FROM (SELECT a.TEXT, o.TEXT gone_text, o.IS_POS v, o.COUNT n_rows,
               1 - levenshtein(lower(a.TEXT), lower(o.TEXT)) / greatest(length(a.TEXT), length(o.TEXT)) sim
        FROM asked a JOIN gone o ON signs(a.TEXT)=signs(o.TEXT)) WHERE sim>=0.5 GROUP BY TEXT) z USING (TEXT)""",
    f"""CREATE VIEW odd AS WITH c AS (SELECT TEXT, v, min(lvl) lvl, count(*) texts, sum(n) n_rows, arg_max(src, n) src, max(n) src_n
  FROM ({votes("(SELECT * FROM m WHERE DECIDED='1' AND NOTES NOT LIKE 'kept%' AND TEXT NOT IN (SELECT TEXT FROM d) AND TEXT NOT IN (SELECT TEXT FROM p))", every_level=True)})
  WHERE lvl<=4 GROUP BY TEXT, v),
o AS (SELECT * FROM (SELECT m.*, c.lvl, c.v, c.texts, c.n_rows, c.src, c.src_n FROM m JOIN c USING (TEXT) WHERE c.v<>m.IS_POS)
  QUALIFY row_number() OVER (PARTITION BY TEXT ORDER BY texts DESC, n_rows DESC)=1)
SELECT o.TEXT, o.IS_POS was, o.v carry, o.COUNT, o.Npeople, o.TESTS,
  'similar texts: '||o.texts||' = '||o.v||', '||coalesce(own.texts, 0)||' = '||o.IS_POS||'; '||{_LEVEL.replace('CASE lvl', 'CASE o.lvl')}||' e.g. "'||left(o.src, 60)||'" = '||o.v||' ('||format('{{:,}}', o.src_n)||' rows)' why
FROM o LEFT JOIN c own ON own.TEXT=o.TEXT AND own.v=o.IS_POS
WHERE o.texts>coalesce(own.texts, 0) AND (o.texts>1 OR o.src_n>=n(o.COUNT)) AND o.TEXT NOT IN (SELECT gone FROM pairs)""",
]


def answer(value: str) -> dict:
    value = "NA" if value.upper() == "NA" else value
    if value not in ("0", "1", "NA"):
        raise ValueError("the value must be 0, 1 or NA")
    return {"IS_POS": value}


SHOW_PER_VALUE = 3  # same-start texts shown per value
SHOW_PER_GROUP = 6  # pairs shown per value on a group's card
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
    """The decided texts that open like this one (start(x)) but read differently (template(x)), as a table: a count
    per value, the start they all share, then IS_POS, rows and the text after the shared start, this entry first and
    per value the texts with the most rows. Every one of them, full text, goes to <work>/same_start.tsv."""
    tsv = Path(work) / "same_start.tsv"
    rows = con.execute(
        "SELECT TEXT, IS_POS, coalesce(try_cast(COUNT AS BIGINT), 0) n FROM dec WHERE start(TEXT)=start($1) "
        "AND TEXT<>$1 AND template(TEXT)<>template($1) AND length(start($1))>=20 ORDER BY n DESC, TEXT", [text]).fetchall()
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


def _left(con, args) -> str:
    changed = con.sql("SELECT count(*) FROM changed").fetchone()[0]
    texts = con.sql("SELECT count(*) FROM asked").fetchone()[0]
    passed = con.sql("SELECT count(*) FROM p").fetchone()[0]
    clear = con.sql("SELECT count(*) FROM prop WHERE clear='1'").fetchone()[0]
    return f"[left: {changed} changed, {texts} other texts ({clear} clear), this one included" + (f"; {passed} passed" if passed else "") + "]"


def changed_card(r: dict, con, args, box, lines) -> list[str]:
    """Texts that look like a changed spelling of gone, decided ones: one (also from the "one" pass, which marks its
    entry `alone`), or a group with the same change."""
    group = con.execute("SELECT TEXT, gone, carry, n(COUNT) n_rows, old_rows FROM changed WHERE grp=$1 "
                        "ORDER BY n_rows DESC, TEXT", [r["grp"]]).fetchall()
    if r.get("alone") == "1":
        group = [g for g in group if g[0] == r["TEXT"]]
    if len(group) == 1:
        out = box([("GONE", r["gone"]), ("NOW", r["TEXT"])], args.propose, args.why)
    else:
        out = box([("CHANGE", r["change"]), ("TEXTS", f"{len(group)}, changed the same way")], args.propose, args.why)
    rest = [("INFO", "looks like a decided text that is gone from the data: does its value still hold?")]
    if len(group) == 1:
        rest += [("was", f"{r['carry']} on the gone text"), ("change", r["change"]),
                 ("rows", f"{r['old_rows']} before, {r['COUNT']} now ({r['Npeople']} people)"), ("tests", r["TESTS"])]
        if r["mixed"] not in ("", "NA"):
            rest.append(("MIXED", f"other gone texts like it had another value:  {r['mixed']}"))
    else:
        for value in ("1", "0", "NA"):
            texts = [g for g in group if g[2] == value]
            if texts:
                rest.append((f"-> {value}", f"{len(texts)} text{'s' if len(texts) != 1 else ''}, {sum(g[3] for g in texts):,} rows now"))
                for g in texts[:SHOW_PER_GROUP]:
                    rest.append(("", f"{textwrap.shorten(g[1], 60)}  =>  {textwrap.shorten(g[0], 60)}"))
                if len(texts) > SHOW_PER_GROUP:
                    rest.append(("", f"... {len(texts) - SHOW_PER_GROUP} more"))
        mixed = con.execute("SELECT count(*) FROM changed WHERE grp=$1 AND mixed IS NOT NULL", [r["grp"]]).fetchone()[0]
        if mixed:
            rest.append(("MIXED", f"{mixed} also look like a gone text with another value: better one by one"))
        rest.append(("", f"all of them: {Path(args.work) / 'batch.tsv'}"))
    rest.append(("", _left(con, args)))
    return out + lines(rest)


def screen_card(r: dict, con, args, box, lines) -> list[str]:
    """Several texts on one card, each with its value, counts, tests and evidence (the batch: passes clear and odd)."""
    rows = [x.split("\t") for x in (Path(args.work) / "batch.tsv").read_text(encoding="utf-8").splitlines()]
    batch = [dict(zip(rows[0], x)) for x in rows[1:]]
    odd = r["screen"] == "odd"
    title = ("decided before, against most of the similar texts" if odd else "similar to decided texts that all agree")
    out = box([("TEXTS", f"{len(batch)}, {title}")], None, None)
    for b in batch:
        value = f"{b['was']} -> {b['carry']}" if odd else b["carry"]
        text = textwrap.wrap(b["TEXT"], SCREEN_WIDTH, break_on_hyphens=False)
        if len(text) > SCREEN_LINES:
            text = [*text[:SCREEN_LINES - 1], "… " + text[-1]]  # the end too: alike texts often differ there
        out += [f" {b['k']:>2}  {text[0]}", *(f"     {x}" for x in text[1:]),
                f"     => {value}   {b['why']}", f"     {n_(b['COUNT'])} rows · {_tests(b['TESTS'])}"]
    left = con.sql(f"SELECT count(*) FROM {'odd' if odd else 'prop WHERE clear=' + chr(39) + '1' + chr(39)}").fetchone()[0]
    return out + [f"[{left} of this kind left, these included]"]


def _tests(tests: str) -> str:
    """The first tests, whole names, about 40 characters of them."""
    names = tests.split("; ")
    keep = [x for i, x in enumerate(names) if i == 0 or len("; ".join(names[:i + 1])) <= 40]
    return "; ".join(keep) + ("; …" if len(keep) < len(names) else "")


def n_(count: str) -> str:
    return f"{int(count):,}" if count.isdigit() else count


def card(r: dict, con, args, box, lines) -> list[str]:
    """TEXT boxed, the proposal under the box, then the tests, status, evidence and what is left."""
    if "screen" in r:
        return screen_card(r, con, args, box, lines)
    if "carry" in r:
        return changed_card(r, con, args, box, lines)
    out = box([("TEXT", r["TEXT"])], args.propose, args.why)

    def has(v):
        return v not in ("", "NA") and not re.fullmatch(r"1:0 0:0 NA:0", v)

    ev = []
    for col, label in (("same_text", "same text, decided both ways"), ("same_template", "same template"),
                       ("alike", "written alike")):
        if has(r.get(col, "")):
            first, *more = r[col].split(" · ")
            ev += [f"{label}:  {first}"] + [" " * (len(label) + 3) + x for x in more]
    ev += same_start_lines(r["TEXT"], r["COUNT"], con, args.work)
    for key, col, label in (("words", "same_words", "word"), ("grade", "same_grade", "same grade")):
        if r.get(key, "") not in ("", "NA") and has(r.get(col, "")):
            ev.append(f"{label} '{r[key]}':  {r[col]}")
    rest = [("tests", r["TESTS"]), ("status", f"{r['status']} · {r['COUNT']} rows · {r['Npeople']} people")]
    rest += [("evidence" if i == 0 else "", x) for i, x in enumerate(ev or ["none"])]
    rest.append(("", _left(con, args)))
    return out + lines(rest)


_COUNTS = ("'1:'||count(*) FILTER (WHERE IS_POS='1')||' 0:'||count(*) FILTER (WHERE IS_POS='0')||' NA:'||"
           "count(*) FILTER (WHERE IS_POS='NA')")

# Is the tally from a partial run? Against the table at HEAD: rows before and now, decided texts before, and those gone
# with nothing like them in the tally (no pair, no text equal but for capitals and punctuation)
_UNMATCHED = f"""h WHERE DECIDED='1' AND n(COUNT)>={FLOOR} AND TEXT NOT IN (SELECT TEXT FROM t)
  AND TEXT NOT IN (SELECT TEXT FROM fell) AND TEXT NOT IN (SELECT gone FROM pairs) AND same(TEXT) NOT IN (SELECT same(TEXT) FROM t)"""
SIZE = f"""SELECT (SELECT coalesce(sum(n(COUNT)), 0) FROM h WHERE n(COUNT)>={FLOOR}) old_rows, (SELECT coalesce(sum(n(COUNT)), 0) FROM t) new_rows,
  (SELECT count(*) FROM h WHERE DECIDED='1' AND n(COUNT)>={FLOOR}) decided, (SELECT count(*) FROM {_UNMATCHED}) unmatched"""
BIGGEST_GONE = f"SELECT IS_POS, COUNT, TEXT FROM {_UNMATCHED} ORDER BY n(COUNT) DESC, TEXT LIMIT 10"

TODO = [
    ("to review: changed texts (one question per group), clear ones (a screen at a time), the others, then odd decisions",
     f"""SELECT 'changed' pass, count(DISTINCT grp) questions, count(*) texts, CAST(coalesce(sum(n(COUNT)), 0) AS BIGINT) n_rows FROM changed
UNION ALL SELECT 'clear', CAST(ceil(coalesce(sum({_LENGTH}), 0)/{SCREEN}) AS BIGINT), count(*), CAST(coalesce(sum(n(COUNT)), 0) AS BIGINT) FROM asked JOIN prop USING (TEXT) WHERE clear='1'
UNION ALL SELECT 'text', count(*), count(*), CAST(coalesce(sum(n(COUNT)), 0) AS BIGINT) FROM asked JOIN prop USING (TEXT) WHERE clear='0'
UNION ALL SELECT 'odd', CAST(ceil(coalesce(sum({_LENGTH}), 0)/{SCREEN}) AS BIGINT), count(*), CAST(coalesce(sum(n(COUNT)), 0) AS BIGINT) FROM odd"""),
    ("no question", """SELECT 'same text as a decided one: takes its value' what, count(*) texts,
       CAST(coalesce(sum(n(t.COUNT)), 0) AS BIGINT) n_rows FROM auto JOIN t USING (TEXT)"""),
    (f"decided texts now under {FLOOR} rows: dropped when written",
     "SELECT IS_POS, count(*) texts, CAST(sum(n(m.COUNT)) AS BIGINT) rows_before FROM m JOIN fell USING (TEXT) WHERE DECIDED='1' GROUP BY 1 ORDER BY 1"),
    ("decided texts gone from the data", """SELECT CASE WHEN TEXT IN (SELECT gone FROM pairs) THEN 'a changed text looks like it'
       WHEN same(TEXT) IN (SELECT same(TEXT) FROM t) THEN 'the same text is there, spelled differently'
       ELSE 'nothing like it: dropped when written' END what, count(*) texts,
       CAST(coalesce(sum(n(COUNT)), 0) AS BIGINT) rows_before FROM gone GROUP BY 1 ORDER BY 1"""),
]

NEXT = {
    "changed": """SELECT * FROM changed WHERE grp=(SELECT grp FROM changed GROUP BY grp ORDER BY sum(n(COUNT)) DESC, grp LIMIT 1)
ORDER BY n(COUNT) DESC, TEXT""",
    "one": "SELECT *, '1' alone FROM changed WHERE grp=getvariable('only_key') ORDER BY n(COUNT) DESC, TEXT LIMIT 1",
    "clear": f"""SELECT a.TEXT, 'clear' screen, propose carry, why, COUNT, Npeople, TESTS FROM asked a JOIN prop USING (TEXT) WHERE clear='1'
{_FITS} ORDER BY n(COUNT) DESC, TEXT""",
    "odd": f"SELECT *, 'odd' screen FROM odd {_FITS} ORDER BY n(COUNT) DESC, TEXT",
    "text": f"""SELECT c.*, propose, why,
  (SELECT string_agg('"'||x.TEXT||'"='||x.IS_POS, ' ') FROM (SELECT * FROM dec WHERE same(TEXT)=same(c.TEXT) LIMIT 4) x) same_text,
  (SELECT string_agg('"'||x.TEXT||'"='||x.IS_POS, ' ') FROM (SELECT * FROM dec WHERE template(TEXT)=template(c.TEXT)
     AND words(c.TEXT)<>'' AND same(TEXT)<>same(c.TEXT) ORDER BY n(COUNT) DESC, TEXT LIMIT 4) x) same_template,
  (SELECT string_agg('"'||x.TEXT||'" = '||x.IS_POS||' ('||format('{{:,}}', n(x.COUNT))||' rows)', ' · ') FROM (SELECT * FROM dec
     WHERE plus(c.TEXT)<>'' AND same(TEXT)<>same(c.TEXT) AND (label(TEXT)=label(c.TEXT) OR chars(TEXT)=chars(c.TEXT))
     ORDER BY n(COUNT) DESC, TEXT LIMIT 4) x) alike,
  words(c.TEXT) words,
  (SELECT {_COUNTS} FROM dec WHERE words(TEXT)=words(c.TEXT) AND words(c.TEXT)<>'') same_words,
  plus(c.TEXT) grade,
  (SELECT {_COUNTS} FROM dec WHERE plus(TEXT)=plus(c.TEXT) AND plus(c.TEXT)<>'' AND words(TEXT)=words(c.TEXT)) same_grade
FROM asked c JOIN prop USING (TEXT)
ORDER BY n(c.COUNT) DESC, c.TEXT LIMIT 1""",
}

# Before the write: (file in the work folder, title, query)
PREVIEW = [
    ("dropped", "texts gone from the data: their rows are dropped",
     """SELECT * FROM (SELECT CASE WHEN DECIDED='0' THEN 'never decided' WHEN TEXT IN (SELECT gone FROM pairs) THEN 'its changed text is decided'
            WHEN same(TEXT) IN (SELECT same(TEXT) FROM t) THEN 'the same text is decided, spelled differently'
            ELSE 'NOTHING LIKE IT' END why, IS_POS, COUNT, TEXT, NOTES
FROM m WHERE TEXT NOT IN (SELECT TEXT FROM t) AND TEXT NOT IN (SELECT TEXT FROM fell) AND TEXT NOT IN (SELECT TEXT FROM kept))
ORDER BY why<>'NOTHING LIKE IT', why, n(COUNT) DESC, TEXT"""),
    ("rare", f"rows of the table under {FLOOR} rows, now or before: dropped",
     f"SELECT IS_POS, DECIDED, h.COUNT was, coalesce(fell.COUNT, h.COUNT) now, TEXT FROM h LEFT JOIN fell USING (TEXT) "
     f"WHERE try_cast(h.COUNT AS BIGINT)<{FLOOR} OR fell.COUNT IS NOT NULL ORDER BY n(h.COUNT) DESC, TEXT"),
    ("ignored", "answers on texts that aren't in this tally: not written",
     "SELECT IS_POS, TEXT, NOTES FROM d WHERE TEXT NOT IN (SELECT TEXT FROM t) ORDER BY TEXT"),
    ("kept", "gone texts kept (NA counts): a text that looks like them has no answer yet",
     "SELECT IS_POS, COUNT, TEXT FROM kept ORDER BY n(COUNT) DESC, TEXT"),
    ("unread", "new texts written without a decision, public once committed: any name or anything personal in them?",
     """SELECT COUNT, Npeople, TESTS, TEXT FROM open WHERE TEXT NOT IN (SELECT TEXT FROM h) ORDER BY n(COUNT) DESC, TEXT"""),
    ("copied", "texts that take the value of the same text, spelled differently",
     "SELECT IS_POS, TEXT, same_as FROM auto ORDER BY TEXT"),
]

# The table written back: the texts of the tally, with their counts and tests, and their
# decision (the answer, else the table's, else the same text's) and note (a gone text's comes along with its value);
# then the gone texts still waiting for an answer, with NA counts. With no answers and the table's own counts as the
# tally it rebuilds the table byte for byte (tests/test_review.py).
WRITE = """SELECT * FROM (
SELECT t.TEXT, coalesce(d.IS_POS, k.IS_POS, a.IS_POS, 'NA') IS_POS,
       CASE WHEN coalesce(d.TEXT, k.TEXT, a.TEXT) IS NULL THEN '0' ELSE '1' END DECIDED, t.TESTS, t.COUNT, t.Npeople,
       coalesce(nullif(d.NOTES, ''), nullif(m.NOTES, 'NA'), nullif(g.NOTES, 'NA'), 'same as: '||left(a.same_as, 60), 'NA') NOTES
FROM t LEFT JOIN m USING (TEXT) LEFT JOIN (SELECT * FROM m WHERE DECIDED='1') k USING (TEXT) LEFT JOIN d USING (TEXT)
LEFT JOIN auto a USING (TEXT)
LEFT JOIN (SELECT p.TEXT, p.carry, m.NOTES FROM pairs p JOIN m ON m.TEXT=p.gone WHERE p.best=1) g
  ON g.TEXT=t.TEXT AND g.carry=coalesce(d.IS_POS, a.IS_POS)
UNION ALL
SELECT TEXT, IS_POS, '1', 'NA', 'NA', 'NA', NOTES FROM kept)
ORDER BY try_cast(COUNT AS BIGINT) DESC NULLS LAST, TEXT"""
MAY_DROP = "SELECT TEXT FROM (SELECT TEXT FROM m UNION SELECT TEXT FROM h) WHERE TEXT NOT IN (SELECT TEXT FROM t)"
LEFTOVER = "COUNT='NA'"  # the gone texts kept: what --drop-gone drops, and what `kanta.refs freeze posneg` refuses

# m (the written table) against h (the table at HEAD)
REPORT = [
    ("added", """SELECT DECIDED, IS_POS, count(*) texts, CAST(sum(n(COUNT)) AS BIGINT) n_rows FROM m
WHERE TEXT NOT IN (SELECT TEXT FROM h) GROUP BY ALL ORDER BY ALL"""),
    ("dropped: gone from the data, or too rare now", """SELECT DECIDED, IS_POS, count(*) texts, CAST(sum(n(COUNT)) AS BIGINT) rows_before FROM h
WHERE TEXT NOT IN (SELECT TEXT FROM m) GROUP BY ALL ORDER BY ALL"""),
    ("IS_POS or DECIDED changed", """SELECT h.IS_POS was, m.IS_POS now, h.DECIDED was_decided, m.DECIDED now_decided, count(*) texts
FROM m JOIN h USING (TEXT) WHERE m.IS_POS<>h.IS_POS OR m.DECIDED<>h.DECIDED GROUP BY ALL ORDER BY ALL"""),
    ("counts refreshed, notes changed", """SELECT count(*) FILTER (WHERE m.COUNT<>h.COUNT) counts_refreshed,
       count(*) FILTER (WHERE m.NOTES<>h.NOTES) notes_changed FROM m JOIN h USING (TEXT)"""),
    ("the table now", f"""SELECT DECIDED, IS_POS, count(*) texts, count(*) FILTER (WHERE {LEFTOVER}) waiting_for_an_answer,
       CAST(sum(n(COUNT)) AS BIGINT) n_rows FROM m GROUP BY ALL ORDER BY ALL"""),
]

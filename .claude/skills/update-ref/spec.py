"""The /update-ref review, for ../_shared/review.py: ref_text_limits.tsv against kanta.learn.ref_text_limits' tally.

Columns as in the files, use called used (a duckdb keyword) (test_name, ref_text, used, lower, upper, lower_override, upper_override, status, rest, sex_text,
age_lo, age_hi, flags, n, people, NOTES; the tally adds the checks and the evidence). Views besides m, h, t, d:
  dec   the evidence: decided pairs (used yes/no in the table, or answered in d) with test_name, ref_text, used, lo, hi
        (the limits in use: the override, else the parse), status, n
  cand  what is left to review, with the tally's parse and evidence (the table's parse when the tally lacks the pair)
        and the table's old values (old_*): kind 'new' (tally pair not in the table), 'changed' (decided pair whose
        tally parse differs: status, lower or upper), 'undecided' (used empty); not answered in d or passed (p) yet
Macros: norm(x) lowercase with only letters/digits kept (e.g. '117-155 g/l' -> '117155gl'); num(x) a number or null.
An answer is yes (use the parse), no, or override:LO..HI (use these limits; one side may be empty: override:..4).
The review's fixed queries: TODO, NEXT (one pass, "pairs"), WRITE, REPORT.
"""
import re
import textwrap

from kanta import config

TABLE_FILE = config.REF_TEXT_LIMITS_FILE
TALLY_NAME = "ref_text_tally.tsv"
WORK = config.TMP_ROOT / "review" / "ref"  # answers and batches, outside the repo
FULL = {"used": "use"}  # use is a duckdb keyword: the review calls the column used
TABLE_COLS = ["test_name", "ref_text", "used", "lower", "upper", "lower_override", "upper_override", "status", "rest",
              "sex_text", "age_lo", "age_hi", "flags", "n", "people", "NOTES"]
KEY = ["test_name", "ref_text"]
DEC_COLS = ["test_name", "ref_text", "used", "lower_override", "upper_override", "NOTES"]
NA = ""
ESCAPECHAR = "\\"  # as the engine reads the table
PARSE = ["lower", "upper", "status", "rest", "sex_text", "age_lo", "age_hi", "flags"]
EVIDENCE = ["value_check", "sex_check", "age_check", "med_in", "pct_below", "pct_in", "pct_above", "v_p05", "v_p25",
            "v_p50", "v_p75", "v_p95", "pct_f", "age_p05", "age_p50", "age_p95", "pct_age_in"]

MACROS = [
    "CREATE MACRO norm(x) AS regexp_replace(lower(x), '[^0-9a-zåäö]', '', 'g')",
    "CREATE MACRO num(x) AS try_cast(x AS DOUBLE)",
]

_SAME = "d.test_name=c.test_name AND d.ref_text=c.ref_text"
VIEWS = [
    """CREATE VIEW dec AS
SELECT test_name, ref_text, used, coalesce(nullif(lower_override, ''), lower) lo,
       coalesce(nullif(upper_override, ''), upper) hi, status, n
FROM m WHERE used IN ('yes', 'no')
  AND NOT EXISTS (SELECT 1 FROM d WHERE d.test_name=m.test_name AND d.ref_text=m.ref_text)
UNION ALL
SELECT d.test_name, d.ref_text, d.used,
       coalesce(nullif(d.lower_override, ''), nullif(t.lower, ''), m.lower, '') lo,
       coalesce(nullif(d.upper_override, ''), nullif(t.upper, ''), m.upper, '') hi,
       coalesce(t.status, m.status) status, coalesce(t.n, m.n, '0') n
FROM d LEFT JOIN m USING (test_name, ref_text) LEFT JOIN t USING (test_name, ref_text)""",
    f"""CREATE VIEW cand AS
WITH c AS (
  SELECT t.test_name, t.ref_text, 'new' kind FROM t
  WHERE NOT EXISTS (SELECT 1 FROM m WHERE m.test_name=t.test_name AND m.ref_text=t.ref_text)
  UNION ALL
  SELECT m.test_name, m.ref_text, 'changed' FROM m JOIN t USING (test_name, ref_text)
  WHERE m.used<>'' AND (m.status<>t.status OR num(m.lower) IS DISTINCT FROM num(t.lower)
                       OR num(m.upper) IS DISTINCT FROM num(t.upper))
  UNION ALL
  SELECT m.test_name, m.ref_text, 'undecided' FROM m WHERE m.used='')
SELECT c.kind, c.test_name, c.ref_text, coalesce(t.n, m.n) n, coalesce(t.people, m.people) people,
       CASE WHEN t.ref_text IS NULL THEN 'no' ELSE 'yes' END in_tally,
       {', '.join(f'coalesce(t.{p}, m.{p}) {p}' for p in PARSE)},
       {', '.join(f't.{e}' for e in EVIDENCE)},
       m.used old_used, m.lower old_lower, m.upper old_upper, m.status old_status,
       m.lower_override old_lower_override, m.upper_override old_upper_override, m.NOTES old_notes
FROM c LEFT JOIN t USING (test_name, ref_text) LEFT JOIN m USING (test_name, ref_text)
WHERE NOT EXISTS (SELECT 1 FROM d WHERE {_SAME})
  AND NOT EXISTS (SELECT 1 FROM p WHERE p.test_name=c.test_name AND p.ref_text=c.ref_text)""",
]

NUM = r"-?(?:\d+(?:\.\d+)?|\.\d+)"


def answer(value: str) -> dict:
    v = value.strip().lower()
    if v in ("yes", "no"):
        return {"used": v, "lower_override": "", "upper_override": ""}
    m = re.fullmatch(rf"override:(?P<lo>{NUM})?\.\.(?P<hi>{NUM})?", v.replace(",", "."))
    if not m or not (m["lo"] or m["hi"]):
        raise ValueError("the answer must be yes, no or override:LO..HI (one side may be empty, e.g. override:..4)")
    if m["lo"] and m["hi"] and float(m["lo"]) > float(m["hi"]):
        raise ValueError("override: LO > HI")
    return {"used": "yes", "lower_override": m["lo"] or "", "upper_override": m["hi"] or ""}


def _num(x: str) -> str:
    """'117.0' -> '117', '0.35' -> '0.35'; '' stays ''."""
    try:
        f = float(x)
    except (TypeError, ValueError):
        return x or ""
    return f"{f:g}"


def limits(lo: str, hi: str) -> str:
    lo, hi = _num(lo), _num(hi)
    if lo and hi:
        return f"{lo} – {hi}"
    return f"≥ {lo}" if lo else f"≤ {hi}" if hi else "no limit"


STATUS_WORDS = {"range": "low and high", "upper": "high only", "lower": "low only", "unparsed": "could not read it",
                "bad_order": "low above high", "skip_therapeutic": "a treatment target, not a reference range",
                "skip_label": "no limit in it (a label)", "skip_no_number": "no limit in it"}
USED_WORDS = {"yes": "used", "no": "not used", "": "not decided, so not used"}
CHECK_WORDS = {"value_ok": "values fit the limits", "value_off": "values don't fit the limits",
               "value_unchecked": "too few values to check", "sex_ok": "sex as the text says",
               "sex_mismatch": "sex not as the text says", "age_ok": "ages as the text says",
               "age_mismatch": "ages not as the text says"}
HALF = 30  # text width inside each of the two boxes


def read_as(lo: str, hi: str, status: str) -> str:
    """What the text was read as: the limits, with words only when they say more than the limits do."""
    words = STATUS_WORDS.get(status, status)
    if not (_num(lo) or _num(hi)):
        return words
    return limits(lo, hi) + ("" if status in ("range", "upper", "lower") else f" ({words})")


def two_boxes(left_title: str, left: list[str], right_title: str, right: list[str]) -> list[str]:
    """Two boxes side by side, as wide together as the card's top box."""
    wrap = lambda xs: [w for x in xs for w in (textwrap.wrap(x, HALF) or [""])]
    left, right = wrap(left), wrap(right)
    n = max(len(left), len(right))
    left, right = left + [""] * (n - len(left)), right + [""] * (n - len(right))
    top = lambda t: f"┌─ {t} " + "─" * (HALF - 1 - len(t)) + "┐"
    out = [f"{top(left_title)}  {top(right_title)}"]
    out += [f"│  {a.ljust(HALF)}│  │  {b.ljust(HALF)}│" for a, b in zip(left, right)]
    out += [f"└{'─' * (HALF + 2)}┘  └{'─' * (HALF + 2)}┘"]
    return out


def items(v: str) -> list[list[str]]:
    """An evidence column: items 'name :: lo :: hi :: used' joined by ' ;; '."""
    return [x.split(" :: ") for x in v.split(" ;; ")] if v not in ("", "NA") else []


def card(r: dict, con, args, box, lines) -> list[str]:
    """TEXT and TEST boxed; then two boxes, the pair in the table now and the proposal; the reason; then the pair's
    rows, the checks, the values against the limits read, the gated shares, and the evidence, one pair per line."""
    out = box([("TEXT", r["ref_text"]), ("TEST", r["test_name"])], None, None)
    def side(x):
        return _num(x) or "—"

    # left: the decision in the table now (the limits in use: the override, else the text's), used or not
    if r["kind"] == "new":
        old = ["not in the table"]
    else:
        ov = bool(r.get("old_lower_override") or r.get("old_upper_override"))
        used = r.get("old_used", "")
        lo, hi = (r["old_lower_override"], r["old_upper_override"]) if ov else (r["old_lower"], r["old_upper"])
        old = [f"low    {side(lo) if used == 'yes' else '—'}", f"high   {side(hi) if used == 'yes' else '—'}",
               USED_WORDS.get(used, used) + (" (set by hand)" if ov and used == "yes" else "")]
    # right: what the text reads in this run
    new = [f"low    {side(r['lower'])}", f"high   {side(r['upper'])}"]
    if r["status"] not in ("range", "upper", "lower"):
        new.append(STATUS_WORDS.get(r["status"], r["status"]))
    out += two_boxes("IN THE TABLE NOW", old, "THE TEXT READS (THIS RUN)", new)
    # the proposal, in words
    try:
        a = answer(args.propose)
    except ValueError:
        a = None
    if a is None:
        prop = args.propose
    elif a["used"] == "no":
        prop = "don't use"
    elif a["lower_override"] or a["upper_override"]:
        prop = f"use {limits(a['lower_override'], a['upper_override'])}, set by hand"
    else:
        prop = f"use what the text reads, {limits(r['lower'], r['upper'])}"
    out += lines([("PROPOSED", prop), ("why", args.why or "")]) + [""]

    def val(c):
        return r.get(c, "") not in ("", "NA")

    def thousands(x):
        try:
            return f"{int(float(x)):,}"
        except ValueError:
            return x

    kind = {"new": "new", "changed": "changed since the table", "undecided": "in the table, not decided yet"}[r["kind"]]
    rest = [("pair", f"{kind} · {thousands(r['n'])} rows · {thousands(r['people'])} people")]
    if r.get("in_tally") != "yes":
        rest.append(("", "not in this tally: no rows to check it against"))
    checks = " · ".join(CHECK_WORDS.get(r[c], r[c]) for c in ("value_check", "sex_check", "age_check") if val(c))
    if checks:
        rest.append(("checks", checks))
    pct = lambda c: r[c] if r[c] == "BELOW_THRESHOLD" else f"{r[c]}%"
    if val("v_p50"):
        med = {"True": ", median inside", "False": ", median outside"}.get(r.get("med_in", ""), "")
        q = " · ".join(f"{lab} {_num(r[p])}" for lab, p in (("5%", "v_p05"), ("25%", "v_p25"), ("median", "v_p50"),
                                                           ("75%", "v_p75"), ("95%", "v_p95")) if val(p))
        rest.append(("values", f"{q}   (against {limits(r['lower'], r['upper'])}{med})"))
    if val("pct_in"):
        rest.append(("rows", f"{pct('pct_below')} below · {pct('pct_in')} inside · {pct('pct_above')} above"))
    who = []
    if val("pct_f"):
        who.append(f"{pct('pct_f')} women")
    if val("age_p50"):
        who.append(f"ages 5% {_num(r['age_p05'])} · median {_num(r['age_p50'])} · 95% {_num(r['age_p95'])}")
    if val("pct_age_in"):
        who.append(f"{pct('pct_age_in')} inside the text's ages")
    if who:
        rest.append(("people", " · ".join(who)))
    if r.get("old_notes"):
        rest.append(("note", r["old_notes"]))
    if val("same_limits_n"):
        rest.append(("", ""))
        rest.append(("same limits", r["same_limits_n"]))
    for col, title in (("same_text", "same text on other tests"), ("same_limits", "other texts with these limits, this test"),
                       ("same_norm", "similar texts, this test"), ("same_test", "other texts, this test")):
        its = items(r.get(col, ""))
        if not its:
            continue
        width = min(36, max(len(x[0]) for x in its))
        rest.append(("", ""))
        rest.append((title, ""))
        for name, lo, hi, used in its:
            rest.append(("", f"{name[:36].ljust(width)}   {limits(lo, hi) if used == 'yes' else '':<14}  {USED_WORDS.get(used, used)}"))
    left = con.sql("SELECT count(*) FROM cand").fetchone()[0]
    passed = con.sql("SELECT count(*) FROM p").fetchone()[0]
    rest += [("", ""), ("", f"[{left} left, this one included" + (f"; {passed} passed" if passed else "") + "]")]
    return out + [l.rstrip() for l in lines(rest)]


TODO = [
    ("to review, per kind", "SELECT kind, count(*) pairs, sum(CAST(n AS BIGINT)) n_rows FROM cand GROUP BY ALL ORDER BY ALL"),
    ("used pairs this tally didn't see (they stay as they are: no rows behind them in this run)",
     """SELECT count(*) not_seen FROM m WHERE used='yes'
  AND NOT EXISTS (SELECT 1 FROM t WHERE t.test_name=m.test_name AND t.ref_text=m.ref_text)"""),
]

_SAME_LIMITS = "num(lo) IS NOT DISTINCT FROM num(c.lower) AND num(hi) IS NOT DISTINCT FROM num(c.upper)"
_ITEM = "x.ref_text||' :: '||x.lo||' :: '||x.hi||' :: '||x.used"
NEXT = {"pairs": f"""SELECT c.*,
  (SELECT string_agg(x.test_name||' :: '||x.lo||' :: '||x.hi||' :: '||x.used, ' ;; ') FROM (SELECT * FROM dec
     WHERE ref_text=c.ref_text AND test_name<>c.test_name ORDER BY CAST(n AS BIGINT) DESC LIMIT 5) x) same_text,
  (SELECT count(*) FILTER (WHERE used='yes')||' used, '||count(*) FILTER (WHERE used='no')||' not used' FROM dec
   WHERE test_name=c.test_name AND ref_text<>c.ref_text AND (c.lower<>'' OR c.upper<>'')
     AND {_SAME_LIMITS} HAVING count(*)>0) same_limits_n,
  (SELECT string_agg({_ITEM}, ' ;; ') FROM (SELECT * FROM dec
     WHERE test_name=c.test_name AND ref_text<>c.ref_text AND (c.lower<>'' OR c.upper<>'')
     AND {_SAME_LIMITS} ORDER BY CAST(n AS BIGINT) DESC LIMIT 4) x) same_limits,
  (SELECT string_agg({_ITEM}, ' ;; ') FROM (SELECT * FROM dec
     WHERE test_name=c.test_name AND ref_text<>c.ref_text AND norm(ref_text)<>norm(c.ref_text)
     AND left(norm(ref_text), 6)=left(norm(c.ref_text), 6) AND NOT ({_SAME_LIMITS})
     ORDER BY CAST(n AS BIGINT) DESC LIMIT 3) x) same_norm,
  (SELECT string_agg({_ITEM}, ' ;; ') FROM (SELECT * FROM dec
     WHERE test_name=c.test_name AND ref_text<>c.ref_text AND left(norm(ref_text), 6)<>left(norm(c.ref_text), 6)
     AND NOT ({_SAME_LIMITS}) ORDER BY CAST(n AS BIGINT) DESC LIMIT 4) x) same_test
FROM cand c
ORDER BY CAST(c.n AS BIGINT) DESC, c.test_name, c.ref_text LIMIT 1"""}

# The table written back: its rows with counts refreshed from the tally (old counts kept for pairs not in it: they were
# >= 5 people when written) and the answers applied (use, overrides, notes when given; an answered pair takes the
# tally's parse); the answered new pairs (parse and counts from the tally). With no answers and the table's own columns
# as the tally it rebuilds the table byte for byte (tests/test_review.py).
_FROM_TALLY = "CASE WHEN d.ref_text IS NOT NULL AND t.ref_text IS NOT NULL THEN t.{0} ELSE m.{0} END {0}"
WRITE = f"""WITH base AS (
  SELECT m.test_name, m.ref_text, coalesce(d.used, m.used) used,
         {_FROM_TALLY.format('lower')}, {_FROM_TALLY.format('upper')},
         coalesce(d.lower_override, m.lower_override) lower_override,
         coalesce(d.upper_override, m.upper_override) upper_override,
         {', '.join(_FROM_TALLY.format(c) for c in ('status', 'rest', 'sex_text', 'age_lo', 'age_hi', 'flags'))},
         coalesce(t.n, m.n) n, coalesce(t.people, m.people) people, coalesce(nullif(d.NOTES, ''), m.NOTES) NOTES
  FROM m LEFT JOIN t USING (test_name, ref_text) LEFT JOIN d USING (test_name, ref_text)),
added AS (
  SELECT d.test_name, d.ref_text, d.used, t.lower, t.upper, d.lower_override, d.upper_override, t.status, t.rest,
         t.sex_text, t.age_lo, t.age_hi, t.flags, t.n, t.people, d.NOTES
  FROM d JOIN t USING (test_name, ref_text)
  WHERE NOT EXISTS (SELECT 1 FROM m WHERE m.test_name=d.test_name AND m.ref_text=d.ref_text))
SELECT * FROM (SELECT * FROM base UNION ALL SELECT * FROM added)
ORDER BY CAST(n AS BIGINT) DESC, test_name, ref_text"""

_IN_USE = "coalesce(nullif({0}.{1}_override, ''), {0}.{1})"
# m (the written table) against h (the table at HEAD); review.py adds the lost-rows check
REPORT = [
    ("added, per answer", """SELECT used, count(*) added FROM m
WHERE NOT EXISTS (SELECT 1 FROM h WHERE h.test_name=m.test_name AND h.ref_text=m.ref_text) GROUP BY ALL ORDER BY ALL"""),
    ("use changed", """SELECT h.used was, m.used now, count(*) n FROM m JOIN h USING (test_name, ref_text)
WHERE m.used<>h.used GROUP BY ALL ORDER BY ALL"""),
    ("limits in use that changed (override set or removed, parse refreshed on a used pair)",
     f"""SELECT m.test_name, m.ref_text, {_IN_USE.format('h', 'lower')} was_lo, {_IN_USE.format('h', 'upper')} was_hi,
       {_IN_USE.format('m', 'lower')} lo, {_IN_USE.format('m', 'upper')} hi
FROM m JOIN h USING (test_name, ref_text)
WHERE m.used='yes' AND h.used='yes'
  AND (num({_IN_USE.format('m', 'lower')}) IS DISTINCT FROM num({_IN_USE.format('h', 'lower')})
    OR num({_IN_USE.format('m', 'upper')}) IS DISTINCT FROM num({_IN_USE.format('h', 'upper')}))"""),
    ("counts refreshed, notes changed", """SELECT count(*) FILTER (WHERE m.n<>h.n) counts_refreshed,
       count(*) FILTER (WHERE m.NOTES<>h.NOTES) notes_changed
FROM m JOIN h USING (test_name, ref_text)"""),
    ("pairs per use", "SELECT used, count(*) n FROM m GROUP BY ALL ORDER BY ALL"),
]

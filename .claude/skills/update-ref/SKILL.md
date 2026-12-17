---
name: update-ref
description: Review the reference-limits table (src/kanta/engine/data/ref_text_limits.tsv) with a tally from an engine run (kanta.learn.ref_text_limits) as input. Goes through new, changed and undecided test name x reference text pairs one at a time, proposes use yes / no / an override from earlier decisions and the tally's checks (values against the limits, sex, age), records the answers, and writes the table back with refreshed counts and parses. Then privacy scan, pytest, synthetic check and a data commit.
argument-hint: <path to ref_text_tally.tsv (required)>
---

# Reference-limits review: $ARGUMENTS

## The table
`src/kanta/engine/data/ref_text_limits.tsv`, read by `reference_data.get_text_limits` / `ref_range.inject_text_limits`
(rows without numeric limits from the lab get the limits of their test name x cleaned text, `ref_key()`):
```
test_name  ref_text  use  lower  upper  lower_override  upper_override  status  rest  sex_text  age_lo  age_hi  flags  n  people  NOTES
```
- `use` is the decision: `yes` used, `no` not used, empty = nobody decided yet (not used). Nothing is used without a
  `yes`: there is no automatic approval.
- The limits in use: `lower_override`/`upper_override` when set, else `lower`/`upper`, the parse of the text.
- `status`, `rest`, `sex_text`, `age_lo`, `age_hi`, `flags`: the parse and the failed checks the decision was made
  on (status `range`/`upper`/`lower`; `skip_label`, `skip_no_number`, `skip_therapeutic`, `unparsed`, `bad_order`).
- `n`, `people`: rows and people of the last tally that had the pair (>= 5 people).
- `NOTES`: curator notes (`MD 2026-10-29: blacklisted; ...`), empty by default.
- The engine fails loud on a `use` other than yes/no/empty, `yes` without a limit, lower > upper, duplicate keys.

## Setup
Everything runs on this machine, on aggregates (the tally is people-gated).
```bash
PY=/home/pete/.venvs/kanta/bin/python
REPO=/home/pete/Projects/kanta_lab_preprocessing
TALLY=<the tally's path, the skill's argument>
q() { PYTHONDONTWRITEBYTECODE=1 "$PY" "$REPO/.claude/skills/_shared/review.py" --spec "$REPO/.claude/skills/update-ref/spec.py" --tally "$TALLY" "$@"; }
```
`q` reads SQL on stdin (`q --help`; the runner is shared with `/update-posneg`, this review's views and card are
in `spec.py`). In SQL the `use` column is called `used` (`use` is a duckdb keyword); the file keeps `use`. Views (all
strings: order by `CAST(n AS BIGINT)`, compare limits with `num(x)`):
- `m` the table (working tree), `h` the table at HEAD, `t` the tally, `d` the answers so far, `p` the pairs passed
- `dec` the evidence: decided pairs (used yes/no, plus the answers in `d`) with `lo`, `hi` (the limits in use)
- `cand` what is left: `new` (tally pair not in the table), `changed` (decided pair whose tally parse differs:
  status, lower or upper), `undecided` (used empty); with the tally's parse and evidence, the table's old values
  (`old_used`, `old_lower`, ...); not answered or passed yet

Macros: `norm(x)` lowercase, only letters/digits (`117-155 g/l` → `117155gl`); `num(x)` a number or null.

Answers live in `/mnt/disks/data/claude/update_ref/decisions.tsv` (written by `q --decide`, never by hand), so a
review can stop and resume. At the start run `q --status` (answers and passes kept, and whether the table differs
from HEAD). Answers kept, table as at HEAD: a review stopped before writing; ask whether to continue or start over
(then move the file aside). Answers kept and the table changed: the last review was written but not committed; finish
that first (the report, checks and commit of the last step), then start the new one. A pass (`q --decide "1=pass"`)
skips a pair for now: it is no decision and no evidence, the write step ignores it, and it doesn't come up again until
`q --clear-passes` (ask at the start whether to revisit the passes); a later answer replaces it.

## 1. The tally
The input is the path of a `ref_text_tally.tsv` (the skill's argument). Without one, stop and ask for it. It comes
from the WDL's `learn` task (release folder `tallies/`) or from the learner run by hand on the data
VM, each path on its own line:
```bash
OUT=/mnt/disks/data/kanta/tmp/ref_tally
kpy -m kanta.learn.ref_text_limits --out "$OUT"
```
The user copies it to any gitignored folder that syncs to this machine, with the run's engine log
(`<release>.log`, from the top of the release folder) in the same folder or the one above. The tally is never
committed: its counts go into the table. Check it, and read the run from the log:
```bash
python -m kanta.privacy scan "$TALLY"
q --run-info
```
`--run-info` gives the run name (the log's name: it goes in the commit message), when the engine ran and with which
code, and whether `ref_text_limits.tsv` changed since that run (its sha256 in the log's META header against the
working tree and HEAD). A changed table is fine (the review compares the tally with the table as it is now), but say
so. No log, or a log without a META header (an engine from before it): ask which run the tally is from, now (the name
goes in the commit message).

## 2. What is to review
```sql
SELECT kind, count(*) pairs, sum(CAST(n AS BIGINT)) n_rows FROM cand GROUP BY ALL ORDER BY ALL;
-- pairs in used that this tally didn't see: they stay as they are (no rows behind them in this run)
SELECT count(*) not_seen FROM m WHERE used='yes' AND NOT EXISTS (SELECT 1 FROM t WHERE t.test_name=m.test_name AND t.ref_text=m.ref_text)
```
Report the numbers.

## 3. Proposals: earlier decisions first, then the tally's checks, then common sense
An answer is `yes` (use the parse), `no`, or `override:LO..HI` (use these limits; one side may be empty:
`override:..4`). Each proposal names where it comes from, in this order:
1. `same_text`: the same text decided on other test names → their answer, when the tests measure the same thing in
   the same unit (`b-hb` / `e-hb`: yes; `p-krea` vs `u-krea`: no, say so).
2. `same_limits`: decided texts of this test with the same limits (`117-155` and `117-155/kaikki`) → their answer.
3. `same_norm` / `same_test`: the other decided texts of this test (similar text, then most rows): a lab that
   reports the same test with other limits (sex, age) is fine; limits far from the others are a warning.
4. The tally's checks and evidence:
   - parsed (`range`/`upper`/`lower`), no flag → `yes`;
   - `skip_label`, `skip_no_number` (no limit in the text) → `no`;
   - `value_off` → look at the values: a test done mostly on the sick (procalcitonin, troponin) sits above a healthy
     range and is still `yes`; values in another unit or scale (×1000, %) → `no`;
   - `sex_mismatch` / `age_mismatch` → `no` unless the values say the limits are right for the rows anyway;
   - `unparsed` → `override:LO..HI` when the limits are plain in the text (`<125(kts.ohjek)` → `override:..125`),
     else `no`;
   - `skip_therapeutic` (INR 2–3 on warfarin, drug levels): a target range, not a reference range → `no`;
   - `changed`: the parse differs from the decided one (a parser change): compare `was` with the new parse; a fix →
     the old answer (`yes` takes the new parse); an override on the pair → check it still holds.
5. Common sense: a panel text (`Eryt<15,Leuk<10,...`), limits for both sexes in one text, a text cut short (`,n`) →
   `no`, as in the NOTES already there.

Mixed evidence: show it and say it's mixed; don't take the majority silently. When in doubt propose `no` (not used)
and say what is unclear.

## 4. One pair at a time
Most rows first, every kind together; run with `q --save batch` (it saves the pair as k = 1):
```sql
SELECT c.*,
  (SELECT string_agg(x.test_name||' :: '||x.lo||' :: '||x.hi||' :: '||x.used, ' ;; ') FROM (SELECT * FROM dec
     WHERE ref_text=c.ref_text AND test_name<>c.test_name ORDER BY CAST(n AS BIGINT) DESC LIMIT 5) x) same_text,
  (SELECT count(*) FILTER (WHERE used='yes')||' used, '||count(*) FILTER (WHERE used='no')||' not used' FROM dec
   WHERE test_name=c.test_name AND ref_text<>c.ref_text AND (c.lower<>'' OR c.upper<>'')
     AND num(lo) IS NOT DISTINCT FROM num(c.lower) AND num(hi) IS NOT DISTINCT FROM num(c.upper) HAVING count(*)>0) same_limits_n,
  (SELECT string_agg(x.ref_text||' :: '||x.lo||' :: '||x.hi||' :: '||x.used, ' ;; ') FROM (SELECT * FROM dec
     WHERE test_name=c.test_name AND ref_text<>c.ref_text AND (c.lower<>'' OR c.upper<>'')
     AND num(lo) IS NOT DISTINCT FROM num(c.lower) AND num(hi) IS NOT DISTINCT FROM num(c.upper)
     ORDER BY CAST(n AS BIGINT) DESC LIMIT 4) x) same_limits,
  (SELECT string_agg(x.ref_text||' :: '||x.lo||' :: '||x.hi||' :: '||x.used, ' ;; ') FROM (SELECT * FROM dec
     WHERE test_name=c.test_name AND ref_text<>c.ref_text AND norm(ref_text)<>norm(c.ref_text)
     AND left(norm(ref_text), 6)=left(norm(c.ref_text), 6)
     AND NOT (num(lo) IS NOT DISTINCT FROM num(c.lower) AND num(hi) IS NOT DISTINCT FROM num(c.upper))
     ORDER BY CAST(n AS BIGINT) DESC LIMIT 3) x) same_norm,
  (SELECT string_agg(x.ref_text||' :: '||x.lo||' :: '||x.hi||' :: '||x.used, ' ;; ') FROM (SELECT * FROM dec
     WHERE test_name=c.test_name AND ref_text<>c.ref_text AND left(norm(ref_text), 6)<>left(norm(c.ref_text), 6)
     AND NOT (num(lo) IS NOT DISTINCT FROM num(c.lower) AND num(hi) IS NOT DISTINCT FROM num(c.upper))
     ORDER BY CAST(n AS BIGINT) DESC LIMIT 4) x) same_test
FROM cand c
ORDER BY CAST(c.n AS BIGINT) DESC, c.test_name, c.ref_text LIMIT 1
```
Decide the proposal (section 3), then print the pair as a card:
`q --card --propose <answer> --why "<level>: <reason, a few words>"`. The card boxes the text and the test, then two
boxes side by side: the decision **in the table now** (low limit, high limit, used or not; "set by hand" for an
override) and what **the text reads in this run** (low, high);
under them the proposal in words and its reason; then the pair's rows and people, the checks, the values against the
limits read, the gated shares, and the evidence, one decided pair per line. Limits as `82 – 98`, `≤ 4`, `≥ 60`; the
answer syntax (`override:LO..HI`) never shows:
```
╔══ DECIDING ════════════════════════════════════════════════════════╗
║  TEXT   82-98                                                      ║
║  TEST   e-mcv                                                      ║
╚════════════════════════════════════════════════════════════════════╝
┌─ IN THE TABLE NOW ─────────────┐  ┌─ THE TEXT READS (THIS RUN) ────┐
│  low    82                     │  │  low    82                     │
│  high   98                     │  │  high   99                     │
│  used                          │  │                                │
└────────────────────────────────┘  └────────────────────────────────┘
  PROPOSED   use 82 – 98, set by hand
  why        99 doesn't match the text '82-98'; 82 – 98 does, as on the other e-mcv texts

  pair       changed since the table · 5,170,577 rows · 338,340 people
  checks     values fit the limits
  values     5% 80 · 25% 86 · median 90 · 75% 94 · 95% 101   (against 82 – 99, median inside)
  rows       6% below · 85% inside · 9% above

  other texts, this test
             82-98/16V-       82 – 98         used
             82-98/aikuiset   82 – 98         used

             [39 left, this one included]
```
Ask with AskUserQuestion, one question per pair: the question is the card exactly as printed (nothing added before
it); header the text, cut to 12 characters; options in words, the proposal first and marked "(Recommended)":
"Use the text's limits (<limits read>)" (`yes`), "Use <LO – HI> instead" (`override:LO..HI`, only when proposed),
"Don't use" (`no`), "Pass" (skip it for now), "Stop"; four at most (the tool's maximum; it adds a typed answer):
the proposal, the likelier other answer, pass, stop. With no override proposed that is use / don't use / pass / stop;
with one, the override and the likelier of the text's limits and don't use. The other answer, other limits or a
note are typed ("use the text's limits", "use 80 – 100", "don't use, note: panel").
Record it: `q --decide "1=<answer>"` (`yes`, `no`, `override:LO..HI`, `pass`), with `--note 1 "<text>"` when the user gave a
note (start it with the date, as the NOTES already there). Then run the query again for the next pair: its evidence
includes this answer. Go on until no pair is left or the user stops (the rest stays as it is: new pairs stay out,
undecided ones stay undecided, changed ones keep their old parse and answer). On "Stop" with answers recorded, ask once more (AskUserQuestion, header "Stop"): "Save and commit what's answered
(Recommended)": go to the write step with the answers so far; "Keep the answers for later": end here, nothing is
written, `decisions.tsv` keeps them and the next run resumes. With no answers yet, just end. Every 10 pairs or so, say how many are
left (`SELECT count(*) FROM cand`) and how many were passed.

## 5. Write
Table rows with counts refreshed from the tally (old counts kept for pairs not in it: they were >= 5 people when
written) and answers applied (use, overrides, notes when given; an answered pair takes the tally's parse); answered
new pairs (parse and counts from the tally); sorted by rows:
```sql
WITH base AS (
  SELECT m.test_name, m.ref_text, coalesce(d.used, m.used) used,
         CASE WHEN d.ref_text IS NOT NULL AND t.ref_text IS NOT NULL THEN t.lower ELSE m.lower END lower,
         CASE WHEN d.ref_text IS NOT NULL AND t.ref_text IS NOT NULL THEN t.upper ELSE m.upper END upper,
         coalesce(d.lower_override, m.lower_override) lower_override,
         coalesce(d.upper_override, m.upper_override) upper_override,
         CASE WHEN d.ref_text IS NOT NULL AND t.ref_text IS NOT NULL THEN t.status ELSE m.status END status,
         CASE WHEN d.ref_text IS NOT NULL AND t.ref_text IS NOT NULL THEN t.rest ELSE m.rest END rest,
         CASE WHEN d.ref_text IS NOT NULL AND t.ref_text IS NOT NULL THEN t.sex_text ELSE m.sex_text END sex_text,
         CASE WHEN d.ref_text IS NOT NULL AND t.ref_text IS NOT NULL THEN t.age_lo ELSE m.age_lo END age_lo,
         CASE WHEN d.ref_text IS NOT NULL AND t.ref_text IS NOT NULL THEN t.age_hi ELSE m.age_hi END age_hi,
         CASE WHEN d.ref_text IS NOT NULL AND t.ref_text IS NOT NULL THEN t.flags ELSE m.flags END flags,
         coalesce(t.n, m.n) n, coalesce(t.people, m.people) people, coalesce(nullif(d.NOTES, ''), m.NOTES) NOTES
  FROM m LEFT JOIN t USING (test_name, ref_text) LEFT JOIN d USING (test_name, ref_text)),
added AS (
  SELECT d.test_name, d.ref_text, d.used, t.lower, t.upper, d.lower_override, d.upper_override, t.status, t.rest,
         t.sex_text, t.age_lo, t.age_hi, t.flags, t.n, t.people, d.NOTES
  FROM d JOIN t USING (test_name, ref_text)
  WHERE NOT EXISTS (SELECT 1 FROM m WHERE m.test_name=d.test_name AND m.ref_text=d.ref_text))
SELECT * FROM (SELECT * FROM base UNION ALL SELECT * FROM added)
ORDER BY CAST(n AS BIGINT) DESC, test_name, ref_text
```
Run it with `q --out /mnt/disks/data/claude/update_ref/ref_text_limits.tsv`; check the row count (table rows + answered
new pairs), then copy it over `src/kanta/engine/data/ref_text_limits.tsv` (the repo syncs at once: copy a finished
file, never edit in place). With no answers and the table's own columns as tally, this rebuilds the table byte for
byte.

## 6. Report and check
Against HEAD (`h`) now that `m` is the new table:
```sql
SELECT used, count(*) added FROM m
WHERE NOT EXISTS (SELECT 1 FROM h WHERE h.test_name=m.test_name AND h.ref_text=m.ref_text) GROUP BY ALL ORDER BY ALL;
SELECT h.used was, m.used now, count(*) n FROM m JOIN h USING (test_name, ref_text) WHERE m.used<>h.used GROUP BY ALL ORDER BY ALL;
-- the limits in used that changed (override set or removed, parse refreshed on a used pair)
SELECT m.test_name, m.ref_text, coalesce(nullif(h.lower_override, ''), h.lower) was_lo, coalesce(nullif(h.upper_override, ''), h.upper) was_hi,
       coalesce(nullif(m.lower_override, ''), m.lower) lo, coalesce(nullif(m.upper_override, ''), m.upper) hi
FROM m JOIN h USING (test_name, ref_text)
WHERE m.used='yes' AND h.used='yes'
  AND (num(coalesce(nullif(m.lower_override, ''), m.lower)) IS DISTINCT FROM num(coalesce(nullif(h.lower_override, ''), h.lower))
    OR num(coalesce(nullif(m.upper_override, ''), m.upper)) IS DISTINCT FROM num(coalesce(nullif(h.upper_override, ''), h.upper)));
SELECT count(*) FILTER (WHERE m.n<>h.n) counts_refreshed, count(*) FILTER (WHERE m.NOTES<>h.NOTES) notes_changed
FROM m JOIN h USING (test_name, ref_text);
SELECT count(*) lost FROM h WHERE NOT EXISTS (SELECT 1 FROM m WHERE m.test_name=h.test_name AND m.ref_text=h.ref_text);
SELECT used, count(*) n FROM m GROUP BY ALL ORDER BY ALL
```
`lost` must be 0. Then:
```bash
python -m kanta.privacy scan src/kanta/engine/data/ref_text_limits.tsv
pytest -p no:cacheprovider tests
```
and the engine on the small synthetic set before (HEAD) and after (`/engine-change` step 5 commands; the baseline from
a worktree of HEAD when the table is already changed): `compare_runs --expect none` checks the rest of the output;
compare `REFERENCE_RANGE_SOURCE` and the two limit columns' value counts separately. The synthetic set has few of these
pairs: the real effect shows on the next real run; give the user the count to run there:
```bash
clickhouse local -q "SELECT REFERENCE_RANGE_SOURCE v, count() n FROM file('$RUN', Parquet) GROUP BY v ORDER BY v"
```
Report: tally run, pairs reviewed per kind and answer, passed, overrides, limits in use that changed, counts refreshed, pairs
still undecided, checks.

When every check passed, commit the table alone. This skill commits its own table (running it is the ask); it never
pushes. The body is the report:
```bash
q --commit "<run name>" <<'EOF'
<the report: pairs reviewed per kind and answer, overrides, limits in use that changed, counts refreshed, still undecided>

<attribution lines, when the session asks for them>
EOF
```
`--commit` writes `data: ref_text_limits from <run name>`, commits only the table (whatever else is staged), refuses on
master or a detached HEAD, and moves `decisions.tsv` aside (`decisions_<date>.tsv`) so the next review starts clean.
A failed check: stop and report, no commit; the table stays written and `q --status` brings it up next time. Give the
user the commit and `git push` as the next command.

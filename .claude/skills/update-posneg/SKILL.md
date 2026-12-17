---
name: update-posneg
description: Review the free-text pos/neg table (src/kanta/engine/data/pos_text_mapping.tsv) with a tally from an engine run (kanta.learn.posneg) as input. Goes through new keys and undecided rows one at a time (any-test pos/neg texts first, then test-specific "+" texts), suggests a value from earlier decisions on similar texts (regex) and then common sense, records the answers, and writes the table back with refreshed counts. Then privacy scan, pytest, synthetic check and a data commit.
argument-hint: <path to pos_text_tally.tsv (required)>
---

# pos/neg table review: $ARGUMENTS

## The table
`src/kanta/engine/data/pos_text_mapping.tsv`, read by `reference_data.get_pos_text_table` / `outcome.extract_pos`:
```
harmonization_omop::OMOP_ID  MEASUREMENT_FREE_TEXT  extracted::IS_POS  DECIDED  DESC  COUNT  Npeople  NOTES
```
- OMOP `*`: the text means the same on every test (texts with pos/neg). A concept id: the meaning depends on the
  test (`+` texts: `+` on a urine strip is positive, `02+,05+` on an HLA test is a genotype).
- `IS_POS`: 1 positive, 0 negative, NA no value. The engine uses only 0/1 rows: a test-specific entry first, else
  the `*` entry.
- `DECIDED`: 1 = a person reviewed the row (every 0/1 row; an NA row with DECIDED 1 is a decision: ambiguous, a
  package of results, a reference text...). 0 = NA because nobody looked yet. A review sets DECIDED 1.
- **The `*` row decides.** A test row with exactly the same text as a `*` row carries the `*` value and DECIDED; it
  stays in the table because only a test-specific match copies the text into `TEST_OUTCOME_TEXT`. The write step
  keeps them in sync; `tests/test_pos_text_mapping.py` fails if they disagree.
- `NOTES`: curator notes only, `NA` by default.
- Only DECIDED rows are evidence for suggestions.

## Setup
Everything runs on this machine, on aggregates (every key >= 5 people).
```bash
PY=/home/pete/.venvs/kanta/bin/python
REPO=/home/pete/Projects/kanta_lab_preprocessing
TALLY=<the tally's path, the skill's argument>
q() { PYTHONDONTWRITEBYTECODE=1 "$PY" "$REPO/.claude/skills/_shared/review.py" --spec "$REPO/.claude/skills/update-posneg/spec.py" --tally "$TALLY" "$@"; }
```
`q` reads SQL on stdin (see `q --help`; the runner `../_shared/review.py` is shared with `/update-ref`, this
review's views, macros and card are in `spec.py`). Views, short columns `OMOP, TEXT, IS_POS, DECIDED, "DESC", COUNT,
Npeople, NOTES` (strings: order by `CAST(COUNT AS BIGINT)`; `DESC` is a keyword: write `t."DESC"` or `"DESC"`):
- `m` the table (working tree), `h` the table at HEAD, `t` the tally, `d` the answers so far, `p` the keys passed
- `dec` the evidence: decided rows plus the answers in `d`
- `cand` what is left to review: tally keys not in the table (`new`) and rows with DECIDED 0 (`undecided`), not
  answered or passed yet; test keys whose text has a `*` row are left out (the `*` row decides them)

Macros (regex): `norm(x)` lowercase, only letters/digits/`+`; `words(x)` the pos/neg word forms from a word start
(`neg`, `negat`, `negatiivinen`, `negative`, `pos`, `posit`, `positiivinen`...; not `Post…`, not `Grampositiivinen`); `template(x)` `norm` with each pos/neg word replaced by `#`
(`Tutkimuksen tulos: NEG` and `tutkimuksen tulos POS` are both `tutkimuksentulos#`); `plus(x)` the `+` grades (`++`,
`1+`, `(+)`); `start(x)` the first 40 letters/digits, lowercase (lab reports that share their opening sentence and
differ only in appended form fields).

Answers live in `/mnt/disks/data/claude/update_posneg/decisions.tsv` (written by `q --decide`, never by hand), so a
review can stop and resume. At the start run `q --status` (answers and passes kept, and whether the table differs
from HEAD). Answers kept, table as at HEAD: a review stopped before writing; ask whether to continue or start over
(then move the file aside). Answers kept and the table changed: the last review was written but not committed; finish
that first (the report, checks and commit of the last step), then start the new one. A pass (`q --decide "1=pass"`)
skips an entry for now: it is no decision and no evidence, the write step ignores it, and it doesn't come up again
until `q --clear-passes` (ask at the start whether to revisit the passes); a later answer replaces it.

## 1. The tally
The input is the path of a `pos_text_tally.tsv` (the skill's argument). Without one, stop and ask for it. It comes
from the WDL's `learn` task (release folder `tallies/`) or from the learner run by hand on the data VM, each
path on its own line:
```bash
OUT=/mnt/disks/data/kanta/tmp/posneg
kpy -m kanta.learn.posneg --out "$OUT"
```
The user copies it to any gitignored folder that syncs to this machine, with the run's engine log
(`<release>.log`, from the top of the release folder) in the same folder or the one above. The tally is never
committed: its counts go into the table. Check it, and read the run from the log:
```bash
python -m kanta.privacy scan "$TALLY"
q --run-info
```
`--run-info` gives the run name (the log's name: it goes in the commit message), when the engine ran and with which
code, and whether `pos_text_mapping.tsv` changed since that run (its sha256 in the log's META header against the
working tree and HEAD). A changed table is fine (the review compares the tally with the table as it is now), but say
so. No log, or a log without a META header (an engine from before it): ask which run the tally is from, now (the name
goes in the commit message).

## 2. What is to review
```sql
SELECT CASE WHEN OMOP='*' THEN 'any test' ELSE 'test' END kind, status, count(*) n FROM cand GROUP BY ALL ORDER BY ALL;
-- sync: test rows whose text has a '*' row must carry its value and DECIDED (expect no rows)
SELECT x.OMOP, x.TEXT, x.IS_POS, x.DECIDED, s.IS_POS star, s.DECIDED star_decided
FROM m x JOIN m s ON s.TEXT=x.TEXT AND s.OMOP='*'
WHERE x.OMOP<>'*' AND (x.IS_POS<>s.IS_POS OR x.DECIDED<>s.DECIDED)
```
Report the numbers (sync rows: the write step sets them to the `*` row's values; say so).

## 3. Suggestions: earlier decisions first, then common sense
Each suggestion names where it comes from, in this order; the first level with evidence decides:

**Any-test (`*`) candidates**
1. `same_norm`: decided `*` texts equal once case, spaces and punctuation are ignored → their value.
2. `same_template`: decided `*` texts with the same template (the same text around the pos/neg word). Same kind of
   word (both neg, or both pos) → their value; the opposite kind → the opposite value (0↔1; NA stays NA). This tells
   a plain result (`Tutkimuksen tulos: NEG`) from a package or a remark with the same word.
3. `same_start`: decided `*` texts with the same first 40 letters/digits: lab reports with the same result sentence
   and different appended fields (sample type, reason) → their value, once you've read that the shared start holds
   the result. The card shows them as a table (IS_POS, rows, text after the start they share; this entry first, the
   texts with most rows per value) and writes all of them, full text, to `<work>/same_start.tsv`: read the parts
   after the shared start (the same sentence decided both ways is an earlier inconsistency: say so). Weaker: a shared header (`Tutkimuksen tulos: …`, `Viljely Kliiniset tiedot: …`) can be followed by
   different results; then say so and go on.
4. `same_words`: counts of decided values among `*` texts with the same pos/neg words: a hint, quote it with its
   counts, never decide on it alone when it's mixed.
5. Common sense: neg/negat/negatiivinen/ei todettu → 0; pos/posit/positiivinen → 1; both pos and neg, a package of
   several results (`gluk neg ... veri 1+`), a reference or method text, a question (`pos?`) → NA, say why.

**Test-specific candidates**
1. `same_text`: the same text decided on other tests → their value (they agree, or show the split).
2. `same_grade`: decided texts with the same `+` grade on the same test → counts per value.
3. `same_test`: other decided texts on the same test (most rows first).
4. Common sense, from the test (`DESC`): a `+` grade on a presence test (urine strip, `[Presence]`) → 1; a genotype,
   allele list or blood group (`A Rh+`, `02+.05+`) → NA; 0 is rare (allowed).

Mixed evidence: show the counts and say it's mixed; don't take the majority silently. When in doubt suggest NA and
say what is unclear.

## 4. Any-test pass
One entry at a time, most rows first: run with `q --save batch` (it saves the entry as k = 1):
```sql
SELECT c.OMOP, c.TEXT, c.COUNT, c.Npeople, c.status,
  (SELECT string_agg('"'||x.TEXT||'"='||x.IS_POS, ' ') FROM (SELECT * FROM dec WHERE OMOP='*'
     AND norm(TEXT)=norm(c.TEXT) AND TEXT<>c.TEXT LIMIT 4) x) same_norm,
  (SELECT string_agg('"'||x.TEXT||'"='||x.IS_POS, ' ') FROM (SELECT * FROM dec WHERE OMOP='*'
     AND template(TEXT)=template(c.TEXT) AND norm(TEXT)<>norm(c.TEXT)
     ORDER BY CAST(COUNT AS BIGINT) DESC LIMIT 4) x) same_template,
  (SELECT '1:'||count(*) FILTER (WHERE IS_POS='1')||' 0:'||count(*) FILTER (WHERE IS_POS='0')||' NA:'||
          count(*) FILTER (WHERE IS_POS='NA') FROM dec WHERE OMOP='*'
     AND start(TEXT)=start(c.TEXT) AND template(TEXT)<>template(c.TEXT) HAVING count(*)>0) same_start,
  words(c.TEXT) words,
  (SELECT '1:'||count(*) FILTER (WHERE IS_POS='1')||' 0:'||count(*) FILTER (WHERE IS_POS='0')||' NA:'||
          count(*) FILTER (WHERE IS_POS='NA') FROM dec WHERE OMOP='*' AND words(TEXT)=words(c.TEXT)
          AND words(c.TEXT)<>'') same_words,
  (SELECT string_agg(x.OMOP||'='||x.IS_POS, ' ') FROM m x WHERE x.TEXT=c.TEXT AND x.OMOP<>'*') test_rows
FROM cand c WHERE c.OMOP='*'
ORDER BY CAST(c.COUNT AS BIGINT) DESC LIMIT 1
```
Decide the proposal (section 3), then print the entry as a card:
`q --card --propose <value> --why "<level>: <reason, a few words>"`. The card boxes what is being decided (TEXT and
OMOP: `*   (any test)`, or the concept id and its DESC), puts the proposal right under the box, then status, the
evidence that was found (the same-start texts as a table, with the path of their full list), how many test rows
the value is copied to, and how many entries are left (and passed):
```
╔══ DECIDING ════════════════════════════════════════════════════════╗
║  TEXT   5+                                                         ║
║  OMOP   3011397   Hemoglobin [Presence] in Urine by Test strip     ║
╚════════════════════════════════════════════════════════════════════╝
  PROPOSED   1   same test: every + grade decided on this test is 1

  status     new · 300 rows · 200 people
  evidence   same test:  "+"=1 "++"=1 "+++"=1 "+*"=1
             [454 left in this pass, this one included]
```
Ask with AskUserQuestion, one question per entry: the question is the card exactly as printed (nothing added
before it); header the text, cut to 12 characters; four options (the tool's maximum; it adds a typed answer): the
proposed value first, marked "(Recommended)"; the likelier of the other two (NA next to a proposed 0 or 1; next to
a proposed NA, the value its pos/neg word points to); "Pass" (skip it for now); "Stop". The third value, a note
or anything else is typed ("1", "NA, note: package of results").
Record it: `q --decide "1=<value>"` (`1=pass` for a pass), with `--note 1 "<text>"` when the user gave a note. Then run the query again
for the next entry: its evidence includes this answer. Go on until no entry is left or the user stops (the rest
stays as it is: new keys stay out, undecided rows stay undecided). On "Stop" with answers recorded, ask once more (AskUserQuestion, header "Stop"): "Save and commit what's answered
(Recommended)": go to the write step with the answers so far; "Keep the answers for later": end here, nothing is
written, `decisions.tsv` keeps them and the next run resumes. With no answers yet, just end. Every 10 entries or so, say how many are left
(`SELECT count(*) FROM cand WHERE OMOP='*'`) and how many were passed.

## 5. Test pass
New test keys whose text has a decided `*` row get the `*` value at write time, without asking. List them:
```sql
SELECT t.OMOP, t.TEXT, t."DESC", t.COUNT, s.IS_POS star_value
FROM t JOIN dec s ON s.OMOP='*' AND s.TEXT=t.TEXT
WHERE t.OMOP<>'*' AND NOT EXISTS (SELECT 1 FROM m WHERE m.OMOP=t.OMOP AND m.TEXT=t.TEXT)
ORDER BY CAST(t.COUNT AS BIGINT) DESC
```
The rest, one entry at a time (`q --save batch`):
```sql
SELECT c.OMOP, c."DESC", c.TEXT, c.COUNT, c.Npeople, c.status,
  (SELECT string_agg(x.OMOP||'='||x.IS_POS, ' ') FROM (SELECT * FROM dec WHERE TEXT=c.TEXT AND OMOP NOT IN ('*', c.OMOP)
     LIMIT 8) x) same_text,
  plus(c.TEXT) grade,
  (SELECT '1:'||count(*) FILTER (WHERE IS_POS='1')||' 0:'||count(*) FILTER (WHERE IS_POS='0')||' NA:'||
          count(*) FILTER (WHERE IS_POS='NA') FROM dec WHERE OMOP=c.OMOP AND TEXT<>c.TEXT
          AND plus(TEXT)=plus(c.TEXT) AND plus(c.TEXT)<>'') same_grade,
  (SELECT string_agg('"'||x.TEXT||'"='||x.IS_POS, ' ') FROM (SELECT * FROM dec WHERE OMOP=c.OMOP AND TEXT<>c.TEXT
     ORDER BY CAST(COUNT AS BIGINT) DESC LIMIT 6) x) same_test
FROM cand c WHERE c.OMOP<>'*'
ORDER BY CAST(c.COUNT AS BIGINT) DESC LIMIT 1
```
Card, ask and record as in step 4 (the card shows the test and its DESC: the test is what decides a `+` text).

## 6. Write
Table rows with counts refreshed from the tally (old counts kept for keys not in it: they were >= 5 people when
written) and answers applied (value, DECIDED 1, notes when given); answered new keys (counts from the tally); new test
keys of decided `*` texts; then each `*` row's value and DECIDED copied to the test rows of the same text; sorted by
COUNT:
```sql
WITH base AS (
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
ORDER BY CAST(r.COUNT AS BIGINT) DESC, r.OMOP, r.TEXT
```
Run it with `q --out /mnt/disks/data/claude/update_posneg/pos_text_mapping.tsv`; check the row count (table rows +
answered new keys + auto rows), then copy it over `src/kanta/engine/data/pos_text_mapping.tsv` (the repo syncs at
once: copy a finished file, never edit in place). With no answers and the table's own counts as tally, this
rebuilds the table byte for byte.

## 7. Report and check
Against HEAD (`h`) now that `m` is the new table:
```sql
SELECT CASE WHEN OMOP='*' THEN 'any test' ELSE 'test' END kind, IS_POS, count(*) added
FROM m WHERE NOT EXISTS (SELECT 1 FROM h WHERE h.OMOP=m.OMOP AND h.TEXT=m.TEXT) GROUP BY ALL ORDER BY ALL;
SELECT h.IS_POS was, m.IS_POS now, h.DECIDED was_decided, m.DECIDED now_decided, count(*) n
FROM m JOIN h USING (OMOP, TEXT) WHERE m.IS_POS<>h.IS_POS OR m.DECIDED<>h.DECIDED GROUP BY ALL ORDER BY ALL;
SELECT count(*) FILTER (WHERE m.COUNT<>h.COUNT) counts_refreshed, count(*) FILTER (WHERE m.NOTES<>h.NOTES) notes_changed
FROM m JOIN h USING (OMOP, TEXT);
SELECT count(*) lost FROM h WHERE NOT EXISTS (SELECT 1 FROM m WHERE m.OMOP=h.OMOP AND m.TEXT=h.TEXT);
SELECT DECIDED, count(*) n FROM m GROUP BY ALL
```
`lost` must be 0. Then:
```bash
python -m kanta.privacy scan src/kanta/engine/data/pos_text_mapping.tsv
pytest -p no:cacheprovider tests
```
and the engine on the small synthetic set before (HEAD) and after (`/engine-change` step 5 commands; the baseline from
a worktree of HEAD when the table is already changed): `compare_runs --expect none` checks the rest of the output;
compare the `extracted::IS_POS` value counts of the two runs separately (compare_runs doesn't look at it). The
synthetic set has few of these texts: the real effect shows on the next real run; give the user the count to run
there:
```bash
clickhouse local -q "SELECT \"extracted::IS_POS\" v, count() n FROM file('$RUN', Parquet) GROUP BY v ORDER BY v"
```
Report: tally run, rows reviewed per scope and value (new / undecided), passed, values copied to test rows, IS_POS
and DECIDED changes, counts refreshed, rows still undecided, checks.

When every check passed, commit the table alone. This skill commits its own table (running it is the ask); it never
pushes. The body is the report:
```bash
q --commit "<run name>" <<'EOF'
<the report: rows reviewed per scope and value, IS_POS and DECIDED changes, counts refreshed, still undecided>

<attribution lines, when the session asks for them>
EOF
```
`--commit` writes `data: pos_text_mapping from <run name>`, commits only the table (whatever else is staged), refuses on
master or a detached HEAD, and moves `decisions.tsv` aside (`decisions_<date>.tsv`) so the next review starts clean.
A failed check: stop and report, no commit; the table stays written and `q --status` brings it up next time. Give the
user the commit and `git push` as the next command.

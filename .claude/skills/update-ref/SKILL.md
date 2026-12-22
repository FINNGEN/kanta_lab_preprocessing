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
Everything runs on this machine, on aggregates (the tally is people-gated), from the repository root:
```bash
TALLY=<the tally's path, the skill's argument>
q() { PYTHONDONTWRITEBYTECODE=1 "${KANTA_PYTHON:-python}" .claude/skills/_shared/review.py --spec .claude/skills/update-ref/spec.py --tally "$TALLY" "$@"; }
```
`q --help` lists the commands. The review's queries are in `spec.py` (views, macros, `TODO`, `NEXT`, `WRITE`,
`REPORT`, the card); `q` also takes any SQL on stdin, over the views `m` (the table), `h` (the table at HEAD), `t`
(the tally), `d` (the answers), `p` (the passes), `dec` (the evidence: decided pairs plus answers, with `lo`, `hi`,
the limits in use) and `cand` (what is left, with the tally's parse and evidence and the table's old values
`old_*`). In SQL the `use` column is called `used` (a duckdb keyword); everything is a string (order by
`CAST(n AS BIGINT)`, compare limits with `num(x)`; `norm(x)` keeps only letters and digits). Use it to look further
when the evidence is thin, never to write the table.

Answers live in the work folder (`decisions.tsv`, written only by `q --decide`), so a review can stop and resume.
Start with `q --status`: answers kept and the table as at HEAD: a review stopped before writing; ask whether to
continue or start over (then move `decisions.tsv` aside). Answers kept and the table changed: the last review was
written but not committed; finish that first (step 6), then start the new one. A pass (`q --decide "1=pass"`) skips
a pair for now: no decision, no evidence, not written, and it doesn't come up again until `q --clear-passes` (ask at
the start whether to revisit the passes).

## 1. The tally
The input is the path of a `ref_text_tally.tsv` (the skill's argument). Without one, stop and ask for it. It comes
from the WDL's `learn` task (release folder `tallies/`) or from `kanta.learn.ref_text_limits --out <folder>` run by
hand on the data VM. The user copies it to any gitignored folder that syncs here, with the run's engine log
(`<release>.log`) in the same folder or the one above. The tally is never committed: its counts go into the table.
```bash
q --run-info
```
Every `q` that reads the tally first scans it for counts under the people threshold (`kanta.privacy`) and stops on a
finding: report the file, column and rows (never the values); nothing gets reviewed or written, and the learner
needs a fix.
`--run-info` gives the run name (it goes in the commit message), when and with which code the engine ran, and whether
the table changed since that run. A changed table is fine (the review compares the tally with the table as it is
now), but say so. No log, or one without a META header: ask which run the tally is from.

## 2. What is to review
`q --todo`: pairs per kind (`new`: not in the table; `changed`: decided, and the tally's parse differs;
`undecided`: `use` empty) with their rows, and the used pairs this tally didn't see (they stay as they are). Report
the numbers.

## 3. Proposals: earlier decisions first, then the tally's checks, then common sense
An answer is `yes` (use the parse), `no`, or `override:LO..HI` (use these limits; one side may be empty:
`override:..4`). A text that is no reference range settles it first, whatever the other texts say:
`skip_therapeutic` (INR 2–3 on warfarin, drug levels: a target range) → `no`; `skip_label`, `skip_no_number` (no
limit in it) → `no`. When used texts of the same test say otherwise, they may be earlier mistakes: show them and say
so. Otherwise each proposal names where it comes from, in this order:
1. `same_text`: the same text decided on other test names → their answer, when the tests measure the same thing in
   the same unit (`b-hb` / `e-hb`: yes; `p-krea` vs `u-krea`: no, say so).
2. `same_limits`: decided texts of this test with the same limits (`117-155` and `117-155/kaikki`) → their answer.
3. `same_norm` / `same_test`: the other decided texts of this test (similar text, then most rows): a lab that
   reports the same test with other limits (sex, age) is fine; limits far from the others are a warning.
4. The tally's checks and evidence:
   - parsed (`range`/`upper`/`lower`), no flag → `yes`;
   - `value_off` → look at the values: a test done mostly on the sick (procalcitonin, troponin) sits above a healthy
     range and is still `yes`; values in another unit or scale (×1000, %) → `no`;
   - `sex_mismatch` / `age_mismatch` → `no` unless the values say the limits are right for the rows anyway;
   - `unparsed` → `override:LO..HI` when the limits are plain in the text (`<125(kts.ohjek)` → `override:..125`),
     else `no`;
   - `changed`: the parse differs from the decided one (a parser change): compare the old parse with the new; a fix
     → the old answer (`yes` takes the new parse); an override on the pair → check it still holds.
5. Common sense: a panel text (`Eryt<15,Leuk<10,...`), limits for both sexes in one text, a text cut short (`,n`) →
   `no`, as in the NOTES already there.

Mixed evidence: show it and say it's mixed; don't take the majority silently. When in doubt propose `no` (not used)
and say what is unclear.

## 4. One pair at a time
`q --next` prints the next pair (most rows first, every kind together) with its parse, checks and evidence, and
saves it as the batch. Decide the proposal (step 3), then print the card:
`q --card --propose <answer> --why "<level>: <reason, a few words>"`. It boxes the text and the test, shows the
decision in the table now next to what the text reads in this run, the proposal in words, then the pair's rows and
people, the checks, the values against the limits, and the evidence, one decided pair per line.

Ask with AskUserQuestion, one question per pair: the question is the card exactly as printed (nothing added before
it); header the text, cut to 12 characters and trimmed; options in words, the proposal first and marked "(Recommended)":
"Use the text's limits (<limits read>)" (`yes`), "Use <LO – HI> instead" (`override:LO..HI`, only when proposed),
"Don't use" (`no`), "Pass" (skip it for now), "Stop"; four at most (the tool's maximum; it adds a typed answer):
the proposal, the likelier other answer, pass, stop. With no override proposed that is use / don't use / pass / stop;
with one, the override and the likelier of the text's limits and don't use. A text with no limit read (`skip_*`,
`unparsed`) has no "Use the text's limits": use an override, don't use, pass, stop. The other answer, other limits or a
note are typed ("use the text's limits", "use 80 – 100", "don't use, note: panel").

Record it: `q --decide "1=<answer>"` (`yes`, `no`, `override:LO..HI`, `pass`), with `--note 1 "<text>"` when the user
gave a note (start it with the date, as the NOTES already there). Then `q --next` again: its evidence includes this
answer. Go on until no pair is left or the user stops (the rest stays as it is: new pairs stay out, undecided ones
stay undecided, changed ones keep their old parse and answer). Every 10 pairs or so, say how many are left and how
many were passed (the card's last line). On "Stop" with answers recorded, ask once more ("Stop here: <n> answered. Write them now?", AskUserQuestion, header
"Stop"): "Save and commit what's answered (Recommended)": go to step 5; "Keep the answers for later": end here,
nothing is written, and the next run resumes. With no answers yet, just end.

## 5. Write and report
```bash
q --write
q --report
```
`--write` writes the table back whole: counts refreshed from the tally (kept for pairs not in it), answers applied
(use, overrides, notes; an answered pair takes the tally's parse) and answered new pairs. It refuses, writing
nothing, when a row would be lost, a key doubled or a new pair isn't in the tally: report that and stop. `--report`
compares it with HEAD (added per answer, use changed, the limits in use that changed, counts refreshed, pairs per
use) and exits 1 when a row is lost: stop there too.

## 6. Check and commit
```bash
pytest -p no:cacheprovider tests
```
(`test_privacy_scan` scans the table; the pre-commit hook scans it again at `--commit`.)
Then the engine on the small synthetic set before (HEAD) and after (`/engine-change` step 5 commands; the baseline
from a worktree of HEAD, as the table is already changed): `release_diff --expect none` checks the rest of the
output; compare `REFERENCE_RANGE_SOURCE` and the two limit columns' value counts separately. The synthetic set has
few of these pairs: the real effect shows on the next real run; give the user the count to run there:
```bash
clickhouse local -q "SELECT REFERENCE_RANGE_SOURCE v, count() n FROM file('$RUN', Parquet) GROUP BY v ORDER BY v"
```
Report: tally run, pairs reviewed per kind and answer, passed, overrides, limits in use that changed, counts
refreshed, pairs still undecided, checks.

When every check passed, commit the table alone. This skill commits its own table (running it is the ask); it never
pushes. The body is the report:
```bash
q --commit "<run name>" <<'EOF'
<the report>

<attribution lines, when the session asks for them>
EOF
```
`--commit` writes `data: ref_text_limits from <run name>`, commits only the table (whatever else is staged), refuses
on master or a detached HEAD, and moves `decisions.tsv` aside so the next review starts clean. A failed check: stop
and report, no commit; the table stays written and `q --status` brings it up next time. Give the user the commit and
`git push` as the next command.

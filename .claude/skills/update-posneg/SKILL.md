---
name: update-posneg
description: Review the free-text pos/neg table (src/kanta/engine/data/pos_text_mapping.tsv) with a tally from an engine run (kanta.learn.posneg) as input. Decisions of concepts the mapping moved are carried over first, one question per concept; then goes through new keys and undecided rows one at a time (any-test pos/neg texts first, then test-specific "+" texts), suggests a value from earlier decisions on similar texts (regex) and then common sense, records the answers, and writes the table back with refreshed counts. Then privacy scan, pytest, synthetic check and a data commit.
argument-hint: <path to pos_text_tally.tsv (required)> [prune soft|hard]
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
- `NOTES`: curator notes only, `NA` by default. Only DECIDED rows are evidence for suggestions.

## Setup
Everything runs on this machine, on aggregates (every key >= 5 people), from the repository root:
```bash
TALLY=<the tally's path, the skill's argument>
q() { PYTHONDONTWRITEBYTECODE=1 "${KANTA_PYTHON:-python}" .claude/skills/_shared/review.py --spec .claude/skills/update-posneg/spec.py --tally "$TALLY" "$@"; }
```
`q --help` lists the commands. The review's queries are in `spec.py` (views, macros, `TODO`, `NEXT`, `WRITE`,
`REPORT`, the card); `q` also takes any SQL on stdin, over the views `m` (the table), `h` (the table at HEAD), `t`
(the tally), `d` (the answers), `p` (the passes), `dec` (the evidence: decided rows plus answers) and `cand` (what is
left), short columns as in the table (`OMOP, TEXT, IS_POS, DECIDED, "DESC", COUNT, Npeople, NOTES`; `dec` and
`cand` carry fewer: `SELECT * ... LIMIT 1` shows them; all strings), and the macros
`norm`, `words`, `template`, `start`, `plus` (see `spec.py`). Use it to look further when the evidence is thin, never
to write the table.

Answers live in the work folder (`decisions.tsv`, written only by `q --decide`), so a review can stop and resume.
Start with `q --status`: answers kept and the table as at HEAD: a review stopped before writing; ask whether to
continue or start over (then move `decisions.tsv` aside). Answers kept and the table changed: the last review was
written but not committed; finish that first (step 6), then start the new one. A pass (`q --decide "1=pass"`) skips
an entry for now: no decision, no evidence, not written, and it doesn't come up again until `q --clear-passes` (ask
at the start whether to revisit the passes).

With `prune soft` or `prune hard` after the tally's path, do no review: `q --status`, `q --run-info`, then step 7.

## 1. The tally
The input is the path of a `pos_text_tally.tsv` (the skill's argument). Without one, stop and ask for it. It comes
from the WDL's `learn` task (release folder `tallies/`) or from `kanta.learn.posneg --out <folder>` run by hand on
the data VM. The user copies it to any gitignored folder that syncs here, with the run's engine log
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
`q --todo`: concepts that look moved, entries per pass and status, test rows out of sync with their `*` row (the write step fixes them: say
so), and the new test keys of decided `*` texts (they take the `*` value without a question). Report the numbers.

## 3. Suggestions: earlier decisions first, then common sense
Each suggestion names where it comes from. Two rules come before the levels, in both passes; otherwise the first level
with evidence decides:
- **Inconclusive**: `+/-`, `-/+`, `+/-*`, `Resultat: +/-` and the like → NA. A grade with it doesn't change that; a
  plain weak positive (`heikko pos`, `heikko+`) is not this and stays 1.
- **Several pos/neg in one text**: NA, also when they all agree, if they are results of different tests or targets (a
  package: `gluk neg ... prot neg nitr neg`, chlamydia and gonorrhoea, blood group and antibody screen). Only when
  every one of them is about the same result do they count as one → its value: the result said twice (`Tehty;
  NEGATIIVINEN; NEGATIIVINEN`), or next to its reference (`Tutkimuksen tulos: Negat. Viitearvot: Negat.`). Can't tell
  → NA.

Some earlier decisions go against the second rule (all-negative packages decided 0): don't follow them as evidence,
name them on the card.

**Any-test (`*`) entries**
1. `same_norm`: decided `*` texts equal once case, spaces and punctuation are ignored → their value.
2. `same_template`: decided `*` texts with the same text around the pos/neg word. Same kind of word (both neg, or
   both pos) → their value; the opposite kind → the opposite value (0↔1; NA stays NA). This tells a plain result
   (`Tutkimuksen tulos: NEG`) from a package or a remark with the same word.
3. `same_start`: decided `*` texts with the same first 40 letters/digits: lab reports with the same result sentence
   and different appended fields → their value, once you've read that the shared start holds the result. The card
   shows them as a table and writes all of them, full text, to `same_start.tsv` in the work folder: read the parts
   after the shared start (the same sentence decided both ways is an earlier inconsistency: say so). Weaker: a shared
   header (`Tutkimuksen tulos: …`) can be followed by different results; then say so and go on.
4. `same_words`: counts of decided values among `*` texts with the same pos/neg words: a hint, quote it with its
   counts, never decide on it alone when it's mixed.
5. Common sense: neg/negat/negatiivinen/ei todettu → 0; pos/posit/positiivinen → 1; a package with
   one pos/neg and other results (`gluk neg ... veri 1+`), a reference or method text, a question (`pos?`) → NA, say
   why.

**Test-specific entries**
1. `info`: why the entry is there. A concept that moved, with this text decided on the old one → that value.
2. `same_analyte`, `same_text`: the same text decided on concepts with the same analyte, and counts per value over all
   other tests → their value (they agree, or show the split).
3. `same_grade`: decided texts with the same `+` grade on the same test → counts per value.
4. `same_test`: other decided texts on the same test (most rows first).
5. Common sense, from the test (`DESC`): a `+` grade on a presence test (urine strip, `[Presence]`) → 1; an HLA
   genotype (`02+.05+`, `02-,0302+`), allele list or blood group (`A Rh+`) → NA: a genotype is no positive or negative
   result (the HLA rows carry the note `HLA genotype`); 0 is rare (allowed).

Mixed evidence: show the counts and say it's mixed; don't take the majority silently. An earlier decision that goes
against a common-sense rule (a `+` grade on a urine strip decided NA) is a likely earlier mistake: propose by the
rule, and show the decision with its value on the card. When in doubt suggest NA and say what is unclear.

## 4. The passes
### Moved concepts first, one question per concept
A new harmonisation table can give the same tests another concept (`Protein [Presence] in Urine by Test strip` →
`Protein [Presence] in Urine`): every `+` text then comes up as new although it was decided before. `q --next move`
finds such a concept from the counts alone (view `moves` in `spec.py`: the new concept gained the texts and rows the
old one lost) and saves its texts as the batch, each with the old concept's value (`carry`). It is an inference, so
the user confirms it; compare the two names yourself, which the counts can't.

Print `q --card --propose "carry all <n> over" --why "<reason>"` and ask with AskUserQuestion (the card as the
question; header the analyte), with four options: "Carry all over", "One by one", "Pass", "Stop". Mark the first
"(Recommended)", or "One by one" when the names mean different things, or texts decided on both concepts disagree.
- Carry all over: `q --decide carry`.
- One by one: `q --next one:<new OMOP>` until it is empty, each entry asked as below with the old value proposed.
- Pass: `q --decide "1-<n>=pass"`.

Then `q --next move` again, until nothing is left. The old concepts' rows stay in the table, unused, until a prune
(step 7).

### Then one entry at a time
The any-test pass (`q --next any`), then the test pass (`q --next test`): each prints the next entry (most
rows first) with its evidence columns and saves it as the batch. Decide the proposal (step 3), then print the card:
`q --card --propose <value> --why "<level>: <reason, a few words>"`. It boxes TEXT and OMOP, puts the proposal under
the box, then status, the evidence found, how many test rows the value is copied to, and how many entries are left.

Ask with AskUserQuestion, one question per entry: the question is the card exactly as printed (nothing added before
it); header the text, cut to 12 characters and trimmed; four options (the tool's maximum; it adds a typed answer): the proposed
value first, marked "(Recommended)"; the likelier of the other two (NA next to a proposed 0 or 1; next to a proposed
NA, the value its pos/neg word points to); "Pass" (skip it for now); "Stop". The third value, a note or anything
else is typed ("1", "NA, note: package of results").

Record it: `q --decide "1=<value>"` (`1=pass` for a pass), with `--note 1 "<text>"` when the user gave a note. Then
`q --next <pass>` again: its evidence includes this answer. Go on until the pass is empty or the user stops (the
rest stays as it is: new keys stay out, undecided rows stay undecided). Every 10 entries or so, say how many are left
and how many were passed (the card's last line). On "Stop" with answers recorded, ask once more ("Stop here: <n> answered. Write them now?", AskUserQuestion,
header "Stop"): "Save and commit what's answered (Recommended)": go to step 5; "Keep the answers for later": end
here, nothing is written, and the next run resumes. With no answers yet, just end.

## 5. Write and report
```bash
q --write
q --report
```
`--write` writes the table back whole: counts refreshed from the tally (kept for keys not in it), answers applied
(value, DECIDED 1, notes), answered new keys, new test keys of decided `*` texts, and every `*` value copied to the
test rows of its text. It refuses, writing nothing, when a row would be lost, a key doubled or a new key isn't in
the tally: report that and stop. `--report` compares it with HEAD (added per pass and value, IS_POS and DECIDED
changes, counts refreshed, rows per DECIDED) and exits 1 when a row is lost: stop there too.

## 6. Check and commit
```bash
pytest -p no:cacheprovider tests
```
(`test_privacy_scan` scans the table; the pre-commit hook scans it again at `--commit`.)
Then the engine on the small synthetic set before (HEAD) and after (`/engine-change` step 5 commands; the baseline
from a worktree of HEAD, as the table is already changed): `release_diff --expect
extracted::IS_POS,extracted::TEST_OUTCOME_TEXT,qc,QC_NOTES` checks that nothing else moved (qc and its notes: the
outcome conflicts follow from IS_POS).
The synthetic set has few of these texts: the real effect shows on the next real run; give the user the count to run
there:
```bash
clickhouse local -q "SELECT \"extracted::IS_POS\" v, count() n FROM file('$RUN', Parquet) GROUP BY v ORDER BY v"
```
Report: tally run, decisions carried over per moved concept (old → new), entries reviewed per pass and value (new /
undecided), passed, values copied to test rows, IS_POS
and DECIDED changes, counts refreshed, rows still undecided, checks.

When every check passed, commit the table alone. This skill commits its own table (running it is the ask); it never
pushes. The body is the report:
```bash
q --commit "<run name>" <<'EOF'
<the report>

<attribution lines, when the session asks for them>
EOF
```
`--commit` writes `data: pos_text_mapping from <run name>`, commits only the table (whatever else is staged), refuses
on master or a detached HEAD, and moves `decisions.tsv` aside so the next review starts clean. A failed check: stop
and report, no commit; the table stays written and `q --status` brings it up next time. Then offer the soft prune
(step 7), and give the user the commit(s) and `git push` as the next command.

## 7. Prune: old rows out of the table
Never part of a review's commit. Rows that no longer match anything do no harm (the engine never matches them), but
they count as evidence. Two prunes:
- `soft`: the rows of concepts gone from the harmonisation table. Offered after every review, also one stopped early,
  once it is committed: run `q --prune soft`; with no rows, or only "only here" rows the user kept before, say nothing;
  when it prints `blocked:` (e.g. moved concepts left), say why it has to wait, in one line. Otherwise ask with
  AskUserQuestion (header "Soft prune"; the counts and the "only here" rows in the question): "Drop <n>, keep the <m>
  decided only here (Recommended)", "Choose per row" (then one question per "only here" row), "Not now".
- `hard`: only when the user asks, after a release: every row whose key isn't in the tally of its final, full run. Ask
  the user to confirm that the run `--run-info` names is that one (the script can't know).

```bash
q --prune soft
q --prune soft --drop
```
The first only lists: undecided rows, decided ones whose text has the same value on a row that stays ("copied"), and
decisions found nowhere else ("only here"), numbered. For a hard prune, report the counts, then ask about each "only
here" row (keep it, or drop it) and whether to go ahead. The second drops the first two kinds, plus the "only here"
rows whose numbers are given (`--drop 1 3`). It refuses while an answer, an uncommitted table or a moved concept
waits, when a row to drop is in the tally, and when the tally's run was a `--test` run or used another harmonisation
table.

Then the checks of step 6, and `q --commit "<run name>, <soft | hard> prune"` with the counts in the body
(not `q --report`: it stops on any lost row).

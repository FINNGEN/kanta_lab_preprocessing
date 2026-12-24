---
name: update-posneg
description: Review the free-text pos/neg table (src/kanta/engine/data/pos_text_mapping.tsv, which free texts mean a positive or negative result) with a tally from an engine run (kanta.learn.posneg, pos_text_tally.tsv). Use it whenever there is a new pos/neg tally, or the user wants to review, update, refresh or correct the pos/neg texts. Checks the tally for personal data and partial runs, asks the clear texts together and the unclear ones one at a time, each with a proposal from earlier decisions, then writes, checks and commits the table.
argument-hint: <path to pos_text_tally.tsv (required)>
---

# pos/neg table review: $ARGUMENTS

## The table
`src/kanta/engine/data/pos_text_mapping.tsv`, read by `reference_data.get_pos_text_table` / `outcome.extract_pos`:
```
MEASUREMENT_FREE_TEXT  extracted::IS_POS  DECIDED  TESTS  COUNT  Npeople  NOTES
```
One row per free text, the same on every test, for texts of at least 100 rows (`POS_TEXT_MIN_RECORDS` in the config). The
review drops rarer ones, decided or not, as it reads the tally and the table: they are never listed, asked or written.
- `IS_POS`: 1 positive, 0 negative, NA no value. A text that means different things on different tests is NA.
- `DECIDED`: 1 = it has a decision (0, 1, or NA: ambiguous, a package of results, a genotype...). 0 = nobody looked: NA,
  and the engine ignores it.
- `TESTS`: some of the tests that carry the text. Context for a decision; nothing reads it.
- `COUNT`, `Npeople`: of the last tally, never added up. NA on a decided text gone from the data that is kept because a
  changed text looks like it and that question isn't answered yet.
- `NOTES`: curator notes, `NA` by default; `same as: <text>` on a value copied from the same text.

## Setup
Everything runs on this machine, on aggregates, from the repository root (`python` below is the project's, `$KANTA_PYTHON`):
```bash
TALLY=<the tally's path, the skill's argument>
q() { PYTHONDONTWRITEBYTECODE=1 "${KANTA_PYTHON:-python}" .claude/skills/_shared/review.py --spec .claude/skills/update-posneg/spec.py --tally "$TALLY" "$@"; }
```
`q --help` lists the commands. `q` also takes any SQL on stdin over the views and macros of `spec.py` (its first lines
explain them), to look further when the evidence is thin, never to write the table.

Answers live in the work folder (`decisions.tsv`, written only by `q --decide`), so a review can stop and resume. Start
with `q --status`: answers kept and the table as at HEAD: a review stopped before writing; ask whether to continue or
start over (then move `decisions.tsv` aside). Answers kept and the table changed: the last review was written but not
committed; finish that first (step 6). No answers and the table changed: it was edited outside a review; say so and go on. A pass (`q --decide "1=pass"`) skips an entry until `q --clear-passes` (ask at the
start whether to revisit the passes).

`python -m kanta.refs verify --brief` says whether the table is frozen (`posneg`). If it is, stop: the review waits for
the freeze to be lifted (`freeze posneg <later date>`), or is a fix for this release (`fetch posneg --hotfix "REASON"`
after the write). Either is the user's decision.

## 1. The tally
The input is the path of a `pos_text_tally.tsv` (the skill's argument). Without one, stop and ask for it. It comes from
the WDL's `learn` task (release folder `tallies/`) or from `kanta.learn.posneg --out <folder>` run by hand on the data
VM. The user copies it to any gitignored folder that syncs here, with the run's engine log (`<release>.log`) in the same
folder or the one above.

The tally itself has every text of at least 5 people; it is never committed.

### First of all: nothing personal in it
The table is public. Before any count or question:
```bash
python -m kanta.privacy scan "$TALLY"
q <<'EOF'
COPY (SELECT TEXT FROM asked UNION SELECT TEXT FROM changed UNION SELECT TEXT FROM auto ORDER BY 1) TO '/dev/stdout' (HEADER false, QUOTE '');
SELECT 'end of the list' AS that_was
EOF
```
The scan finds what has a pattern: dates, phone numbers, half-masked names, emails, personal IDs (`PERSONAL` in
`kanta.privacy`; the learner leaves those texts out, and every `q` command that reads the tally checks again). The list
has the texts that can get into the table: read every one for what no pattern sees, such as a name in plain words.

Tell the user the result either way. When something is found, the review ends here: warn them with the kind, how many
texts, and the text with the personal part as `NNNNN` (in your own words, not a card, which prints it whole). A pass doesn't
keep a text out: `--write` gives it a row as undecided. Then propose what keeps it out for good, never an edit of the tally:
- The current learner would leave it out: the tally is an old one, ask for a new one.
- Else a new or wider pattern in `PERSONAL` (or a rule in `kanta.learn.posneg`). Show the diff, which texts of this tally it
  would leave out (decided ones lose their row), and a made-up line per case for `tests/test_privacy_scan.py`. No list of
  real names: it would be public. Once the user agrees and the tests pass, have the tally made again.

### Then: is it a full run's?
```bash
q --run-info
q --todo
```
`--run-info` gives the run name (for the commit message), when and with which code the engine ran, and whether the table
changed since (fine, but say so). No log, or no META header: ask which run it is from, and whether it was a full one
(the table can't be compared then: say so).

A command that prints `STOP` wrote nothing:
- personal texts or counts under the people threshold: as above; a `--test` run: ask for a full run's tally;
- **a partial run's?** Rows down more than 5%, or more than 5% of the decided texts gone with nothing like them. Its counts
  would replace the table's. Show the message's numbers and ask (header "Tally"): "Stop: get a full run's tally
  (Recommended)", "It is a full run: continue". Only on the second, `q --accept-tally` (for this file only).

Report the numbers of `--todo`.

## 2. Changed texts first
A text can change without changing its meaning: other masking, other processing. The old text is then gone and a new one
turns up without a decision. `q --next changed` pairs them (same pos/neg words and `+` grades in the same order, most
characters the same) and saves the pairs with the same change of characters as one batch, each with the gone text's
value (`carry`). It is an inference: read both texts of every pair
(`batch.tsv` in the work folder; the card shows a few), one character can reverse a meaning.

Print the card with `q --card --propose "<value, or: carry all over>" --why "<reason>"` and ask with AskUserQuestion (the
card as the question; header "Changed"). For one text: the old value "(Recommended)", the likelier other value, "Pass",
"Stop". For a group: "Carry all over", "One by one", "Pass", "Stop", with "One by one" recommended when the card says MIXED
or the change touches what the texts mean.
- Carry over: `q --decide carry`. Another value: `q --decide "1=<value>"`.
- One by one: `q --next one:<grp>` (the batch's `grp`) until it is empty, each asked as one text.
- Pass: `q --decide "1-<n>=pass"`: the gone texts stay in the table and the question comes back in the next review.

Again `q --next changed`, until nothing is left.

## 3. The other undecided texts
The script proposes a value from the first of these with similar decided texts (`LEVELS` in `spec.py`): the same text but
for capitals and punctuation (they agree: no question at all), the same text around the pos/neg word, written alike
(`Resultat: 2+` for `++`), the same first 40 letters with the same single result, the same text around the opposite word.
`+/-` is NA; a time offset (`+02:00`) is NA. Your part is to read the texts and doubt the proposal.

### The clear ones, on one screen
```bash
q --next clear --card
```
Texts whose similar texts all agree, as many as fit in a question (2,000 characters). Read each first: a text that says more than its evidence (another test,
a remark that turns the meaning) is not clear; say so under the card and recommend another value for it.
Ask (the card as the question, exactly as printed; header "Clear texts"): "Accept all (Recommended)" (or "Accept, but
3=NA" when you doubt some), "One by one", "Pass",
"Stop". Exceptions are typed ("all but 3=NA").
- Accept: `q --decide carry --next clear --card` (records and prints the next screen). With exceptions, `carry` first, then
  `q --decide "3=NA"` before the next screen: the last answer counts.
- One by one: go on below; its pass has these texts too.

### The unclear ones, one at a time
```bash
q --next text --card
```
Most rows first. The card has a proposal, or `?` with the reason (no similar text, or MIXED). For a `?`, decide by these
and print it again with `q --card --propose <value> --why "<reason, a few words>"`:
- `gone from the data: ...` in the reason: this may be that text with another word; if the meaning is the same → its value.
- **Several results in one text** (a package: `gluk neg ... prot neg`; chlamydia and gonorrhoea) → NA, also when they all
  agree. One result said twice, or next to its reference (`Tulos: Negat. Viitearvot: Negat.`) → its value. Some earlier
  packages were decided 0: name them, don't follow them.
- **Common sense**: neg/negatiivinen/ei todettu → 0; pos/positiivinen, a plain `+` grade, a weak positive (`heikko+`) → 1;
  a blood group, HLA genotype or allele list, a reference or method text, a question (`pos?`), a voided or
  swapped sample → NA. A positive that says it isn't confirmed (`+, ei varm.`): no rule yet, ask with 1 and NA side by side. The tests help to tell
  them apart; positive on some of its tests only → NA.
- `same start` on the card: a shared header can be followed by different results; `word` and `same grade` are counts,
  hints only. MIXED: give the counts, never follow the majority silently. In doubt NA, and say what is unclear.
- When a look at the data could change the answer, offer it as an option ("Check the data first") with one query for the
  data VM: [data-queries.md](data-queries.md).

Ask with AskUserQuestion, one question per text: the card exactly as printed (shortened when it ends with a `NOTE` on its
length); header the text cut to 12 characters; the
proposed value "(Recommended)", the likelier other one, "Pass", "Stop". Anything else is typed. Then answer and get the next
card in one call: `q --decide "1=<value>" --next text --card`, with `--note 1 "<text>"` for the user's note, `1=pass` to pass.

On "Stop" with answers recorded ask (header "Stop"): "Save and commit what's answered (Recommended)": step 4; "Keep the
answers for later": end here, the next run resumes.

### Last: decisions that don't fit
```bash
q --next odd --card
```
Decided texts that most of their similar texts disagree with, with the value those have: an old slip, or the text is
different for a reason. Same screen and options as the clear ones, "Change all" for "Accept all"; recommend it only for
those where the texts say the same. To keep one as it is: `q --decide "2=<its value>" --note 2 "kept: <reason>"`; the note
keeps it from coming up in every review.

## 4. Look before writing
```bash
q --preview
```
Report it to the user before the write:
- **dropped**: texts gone from the data, and why each can go. Show those marked `NOTHING LIKE IT` with their old counts.
- **rare**: rows of the table that are now under 100 rows. Say how many, and how many had a 0 or 1.
- **kept**: gone texts whose question isn't answered.
- **unread**: new texts written without a decision. Personal data in one: stop, as in step 1.

Ask (header "Write") "Write the table (Recommended)" or "Not yet".

## 5. Write and report
```bash
q --write
q --report
```
`--write` writes the table back whole: the texts of the tally, with their counts and their
decision (the answer, else the table's, else the same text's), then the kept gone texts with NA counts. With no answers it is a plain refresh of the
counts. It refuses, writing nothing, when a decided text of the tally would be lost or a key doubled. `--report` compares it with
HEAD and exits 1 when a decided text of the tally is lost: stop there too.

## 6. Check and commit
```bash
pytest -p no:cacheprovider tests
```
Then the engine on the small synthetic set before (HEAD) and after (`/engine-change` step 5 commands; the baseline from a
worktree of HEAD, as the table is already changed): `release_diff --expect
extracted::IS_POS,extracted::TEST_OUTCOME_TEXT,qc,QC_NOTES` checks that nothing else moved (qc and its notes: the outcome
conflicts follow from IS_POS). The synthetic set has few of these texts: the real effect shows on the next real run; give
the user the count to run there:
```bash
clickhouse local -q "SELECT \"extracted::IS_POS\" v, count() n FROM file('$RUN', Parquet) GROUP BY v ORDER BY v"
```
Report: tally run, changed texts carried over or given another value, texts reviewed per value, passed, copied, dropped,
kept, IS_POS and DECIDED changes, undecided texts and their rows, checks.

When every check passed, commit the table alone. This skill commits its own table (running it is the ask); it never
pushes. The body is the report:
```bash
q --commit "<run name>" <<'EOF'
<the report>

<attribution lines, when the session asks for them>
EOF
```
`--commit` writes `data: pos_text_mapping from <run name>`, commits only the table (whatever else is staged), refuses on
master or a detached HEAD, and moves `decisions.tsv` aside so the next review starts clean. A failed check: stop and
report, no commit.

## 7. Freeze
In a release, the table is frozen before the run whose summaries go to the OMOP mapping (README, Running a release, step
1). Ask (header "Freeze"): "Freeze now", "Don't freeze yet".

A frozen table can't change, so no gone text may still wait for an answer: `q --drop-gone` lists them. When there are
some, show them and ask: "Answer them now (Recommended)" (step 2, then write and commit); "Drop them" (`q --drop-gone now`,
then `q --commit "<run name>, gone texts dropped"`; the changed texts stay undecided); "Don't freeze yet".

Then give the user the commands (the lock is a data commit of its own):
```bash
python -m kanta.refs freeze posneg <date>
git commit -m "data: refs freeze posneg <date>" -- src/kanta/refs/refs.lock.tsv
```
The freeze refuses while a gone text waits. After the release, `freeze posneg <later date>` lifts it.

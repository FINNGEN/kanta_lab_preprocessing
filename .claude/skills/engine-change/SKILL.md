---
name: engine-change
description: Make one change to the engine (src/kanta/engine: filters, pipes, or the tables it reads) and prove on synthetic data that only the planned columns and tests changed. Plan, synthetic baseline, one change with a test, pytest, release_diff --expect against the plan, then a report with commits split by kind. Use for any engine behaviour change.
argument-hint: <the change, e.g. map unit "mmol/moll" to "mmol/mol">
---

# Engine change: $ARGUMENTS

One change per run of this skill. AGENTS.md (privacy, synthetic data only, units conventions) and
`src/kanta/engine/AGENTS.md` apply throughout. Machine paths (synthetic sets, Python) are in `CLAUDE.local.md`.

## 1. Plan, then wait
Read the code first (`src/kanta/engine/pipes.py` `run_all`, the filter in `src/kanta/engine/filters/`, the tables in
`src/kanta/engine/data/` it reads through `reference_data.py`). Then write the plan:

```
Plan
  Where:     <file:function>, step <n> of pipes.run_all
  Tables:    <engine/data tables read or changed, or none>
  Kind:      <global truth (engine) | test-specific (secondary injection: harmonisation table, not here)>
  Expected:  fields that change: <rows, unit_post_inj, unit, omop, harmonised_unit, harmonised_value, factor, qc,
             imputed_outcome, any other output column by its name (QC_NOTES, extracted::IS_POS, ...) | none>; tests: <names | any>; row count: <same | changes because ...>; _errors: <...>
  Test:      <the unit test for the new behaviour and its file>
  Goldens:   <expected to stay the same | expected to change, and how>
```

A unit fix that depends on the test is secondary injection (AGENTS.md, Conventions): stop and say so instead. If the
change is more than a few lines, or touches a table, wait for the user's approval of the plan.

## 2. Baseline (before touching code)
On the small synthetic set, at the current commit, unless one exists for it (`git rev-parse --short HEAD`):

```bash
SET=<small synthetic set folder, from CLAUDE.local.md>
SHA=$(git rev-parse --short HEAD)
python -m kanta.engine --input-file "$SET/synthetic.parquet" --output-prefix "$SET/engine_$SHA/synthetic"
```

If the working tree already has changes, build the baseline from a clean worktree of HEAD in a scratch folder
(`git worktree add <scratch>/base HEAD`, run with `PYTHONPATH=<scratch>/base/src`), never by stashing the user's work.

## 3. Implement
- Only the planned change. No drive-by refactors, no edits to other filters.
- Add a test for the new behaviour that fails before the change and passes after: a short unit test in the existing
  test file of that filter or table (e.g. `tests/test_fix_unit.py`). Only when the behaviour needs the whole pipeline,
  a case in an existing test of `tests/test_e2e.py`. No new golden and no new end-to-end test module.
- Never edit a file matching `*GOLDEN*` (denied in `.claude/settings.json`); never edit `src/kanta/refs/` data or the
  lock (that is `src/kanta/refs/AGENTS.md`).

## 4. pytest
`pytest -p no:cacheprovider tests` (about a minute). If the golden test fails: copy its column diff, label every line
expected (in the plan) or unexpected, and stop. Any other failing test the plan didn't expect: report it and stop. Do not run `--update-goldens` until the user approves; unexpected
differences are a bug in the change, not in the golden.

## 5. Compare against the plan
```bash
python -m kanta.engine --input-file "$SET/synthetic.parquet" --output-prefix "$SET/engine_$SHA-new/synthetic"
python -m kanta.report.release_diff --old "$SET/engine_$SHA/synthetic.parquet" --new "$SET/engine_$SHA-new/synthetic.parquet" \
    --out "$SET/compare_$SHA" --expect <fields from the plan, or none> [--expect-tests <tests>]
```
Fields: `python -m kanta.report.release_diff --help`. Exit 0 and `verdict ...: ok` means only the planned fields (and tests) changed. Exit 2: the runs couldn't be checked. Exit 1: read `verdict.unexpected` in
`summary.json` (the HTML next to it shows the changed pairs); fix the change or explain why the plan was wrong, and say which. For a big change (many tests,
row counts, chunking, performance), repeat on the full set (`make_synthetic.py --sizing scaled`). Compare `_errors`
row counts against the plan too.

## 6. Report and propose commits
```
Plan vs actual:  <same | differences, explained>
Tests:           <n passed>; new test <name>
Compare:         status <ok>; changed fields <field: rows, tests> (synthetic)
Files:           <git status --short: only the planned files>
Commits:         1. engine: <what changed>            (code + its test)
                 2. goldens: <reason>                 (only if approved; the column diff in the body)
                 3. data: <table> from <source>        (only if a table changed; on its own)
```
Commit only when the user asks. CI (`scripts/dev/check_commits.py`) rejects a commit that mixes goldens or data
tables with anything else.

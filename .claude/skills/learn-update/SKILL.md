---
name: learn-update
description: Update a learned table in src/kanta/engine/data (abnormality, posneg, ref_text_limits, coding_system_map) from a real engine run. The learner runs on the data side and proposes a table; check it passes the privacy scan, show what changed, check the engine on synthetic data, and commit the table on its own.
argument-hint: <table or learner, e.g. coding_system_map>
---

# Learned table update: $ARGUMENTS

The learners (`src/kanta/learn/`, see its README) read a real engine run, so they run only in the data environment. They
write a proposed table into an output folder and never into `engine/data/` themselves. A person commits it.

## 1. Which learner, which table
Find the learner and its output in `src/kanta/learn/README.md`. Check that the latest engine run is the one to learn
from (the user says which, or the default latest run).

## 2. Command for the data environment
Give the user the learner's command from the README (the input option differs per learner: `--parquet_file`,
a positional path, `--input`), with every path in a variable on its own line and the output in a folder outside the
repository (`--out`, or run it from that folder), e.g.
```bash
RUN=<engine run parquet>
OUT=<scratch folder>
python -m kanta.learn.coding_system_map --input "$RUN" --out "$OUT"
```
Ask for the log (counts only) and for the proposed table to be copied over the committed one in
`src/kanta/engine/data/` (it syncs back), or for its path.

## 3. Privacy first
```bash
python -m kanta.privacy scan src/kanta/engine/data/<table>
```
Any finding: stop. The table is public once committed. Report the finding (file, column, rows: never the values) and
what the learner should mask or drop. Do not mask cells by hand: fix the learner and rerun.

## 4. What changed
`git diff --stat` on the table, and per key (the table's key columns): rows added, removed, changed, with a few
examples of changed keys. Flag anything surprising (a large share changed, keys lost).

## 5. Engine on synthetic data
`pytest -p no:cacheprovider tests` (goldens: on failure report the column diff and stop), then the engine on the small
synthetic set before and after the table, and `compare_runs.py --expect <fields the table drives>` (see
`/engine-change` step 5 for the commands). Report the verdict.

## 6. Commit on its own
Propose `data: <table> from <run name>` with only the table (and nothing else) in the commit; goldens, if they had to
change and the user approved, in a separate `goldens: <reason>` commit. Commit only when the user asks.

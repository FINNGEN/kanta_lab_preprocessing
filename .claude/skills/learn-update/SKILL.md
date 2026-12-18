---
name: learn-update
description: Update a table a learner proposes whole (today the abnormality limits, src/kanta/engine/data) from a real engine run. The learner runs on the data side and proposes the table; check it passes the privacy scan, show what changed, check the engine on synthetic data, and commit the table on its own. Tables decided row by row from a tally have their own skills (/update-posneg, /update-ref); a change to a learner's code first follows src/kanta/learn/AGENTS.md.
argument-hint: <table or learner, e.g. abnormality>
---

# Learned table update: $ARGUMENTS

For a table a learner proposes whole: the learner (`src/kanta/learn/`, see its README) reads a real engine run, so it
runs only in the data environment, and writes the proposed table into an output folder, never into `engine/data/`. A
person commits it. The rules for every learner and learned table are in `src/kanta/learn/AGENTS.md`: if the learner's
code changed, its synthetic run with privacy traps comes first.

## 1. Which learner, which table
Find the learner, its command, its output and the table's key columns in `src/kanta/learn/README.md`. A table decided
row by row from a tally is not for this skill: `/update-posneg` (`pos_text_mapping.tsv`), `/update-ref`
(`ref_text_limits.tsv`). The organisation codes (`org_codes.tsv.gz`) are not learned: `kanta.refs` builds them from
THL's register (`/refs-update sote`). Check that the latest engine run is the one to learn from (the user says which,
or the default latest run). The engine WDL's learn task already writes and scans the abnormality table
(`abnormality_table`): its output can be used instead of running the learner again.

## 2. Command for the data environment
Give the user the learner's command from the README (the input option differs per learner: `--parquet_file`,
a positional path, `--input`), with every path in a variable on its own line and the output in a folder outside the
repository (`--out`, or run it from that folder), e.g.
```bash
RUN=<engine run parquet>
OUT=<scratch folder>
python -m kanta.learn.abnormality --parquet_file "$RUN"  # run from "$OUT"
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

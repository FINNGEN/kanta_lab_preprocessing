---
name: learn-update
description: Update a learned table in src/kanta/engine/data (abnormality) from a real engine run, or change a learner's code (src/kanta/learn; the pos/neg and reference-limits tables themselves are reviewed with /update-posneg and /update-ref). The learner runs on the data side and proposes a table; check it passes the privacy scan, show what changed, check the engine on synthetic data, and commit the table on its own. A learner code change is first run on synthetic data with privacy traps and scanned.
argument-hint: <table or learner, e.g. abnormality>
---

# Learned table update: $ARGUMENTS

The learners (`src/kanta/learn/`, see its README) read a real engine run, so they run only in the data environment. They
write a proposed table into an output folder and never into `engine/data/` themselves. A person commits it.

## 0. When a learner's code changes
Every change to a learner (`src/kanta/learn/*.py`), however small, before it is used on real data:
1. Run it on synthetic data only: an engine run on the small synthetic set (`CLAUDE.local.md` says where), plus a
   small parquet made up for the change with planted traps: groups of 2-4 people (one person with many rows, rows
   without a FINNGENID, a tail of a few people at the edge of a distribution). Inputs and outputs go to the scratch
   folder, never the repo.
2. `python -m kanta.privacy scan <every output meant for the repo>`: no finding, and each trap must be gone from the
   output (check by key, not only by the scan: the scan sees counts, not people behind a value).
3. Each learned table carries a people count on every row (`tests/test_privacy_scan.py`,
   `test_learned_table_has_people_on_every_row`): a learner that writes a new table adds one.
4. `pytest -p no:cacheprovider tests/test_learn_*.py tests/test_privacy_scan.py`.
Report the trap results, then go on with the steps below when a table is to be updated.

## 1. Which learner, which table
Find the learner and its output in `src/kanta/learn/README.md`. Two tables are not proposed by a learner: the
learner writes a tally and a review skill decides the table with it, `/update-posneg` for `pos_text_mapping.tsv`
(`kanta.learn.posneg`) and `/update-ref` for `ref_text_limits.tsv` (`kanta.learn.ref_text_limits`). Use those skills
for the tables; this one only for a change to their learners (step 0). The organisation codes (`org_codes.tsv.gz`)
are not learned: `kanta.refs` builds them from THL's register (`/refs-update sote`). Check that the latest engine run is the one to learn
from (the user says which, or the default latest run).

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

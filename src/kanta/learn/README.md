# learn

Tables the engine reads, learned from an engine run. Each runs after the engine (the WDL tasks named below) and
writes a proposed table: a person reviews it and commits it into `src/kanta/engine/data/` for the next run. None of
them writes into `engine/data` itself.

**Privacy.** The tables are committed, so every row covers at least `kanta.privacy.MIN_N` (5) people, and each table
carries that people count so `python -m kanta.privacy scan` checks it: each WDL task scans its tables and fails on a
finding, and CI scans the committed ones (`tests/test_privacy_scan.py`, which also requires the people column). A
change to a learner is run on synthetic data with privacy traps first, and a proposed table is committed alone after
the checks in [`AGENTS.md`](AGENTS.md).

**Input.** Each learner reads the latest engine run by default (`kanta.runs.latest_engine_output`: the run folder with
the latest date under `$KANTA_DATA_ROOT/engine/`; abnormality its `_RELEASE` parquet, the others the main output).
Pass the input to use another run.

## abnormality

Estimates per-OMOP low/high abnormality limits from the `H/HH/L/LL` flags in the engine output.

### Main

**`kanta.learn.abnormality`**: for each OMOP ID, sorts values and walks in from each end until the share of abnormal flags drops below each `--thresholds` value (low side: L, LL, A, AA; high side: H, HH, A, AA; out of all flagged rows). It also reports the 5th/95th percentile of the H and L values.

People gates: a concept seen in fewer than 5 people is left out. A limit is one row's value, so it is kept only when at least 5 people have values at or beyond it, counted during the walk over every row (labelled or not; rows without a FINNGENID count as nobody); otherwise that side has no limit (`-inf` / `inf`, `BELOW_THRESHOLD` in the detailed file). `people` (the concept), `low_people` and `high_people` (at or beyond each limit, empty without one) go into the table.

```
python -m kanta.learn.abnormality [--parquet_file <run>_RELEASE.parquet] [--thresholds 0.9 0.95 0.99] [--min-count 5] [--workers N] [--test]
```

The walk runs in `--workers` processes (default: the CPUs), one concept each; their memory is bounded by `--batch-size` (at most two batches of rows in the workers at once), not by their number, with the results in the serial order. Rows tied on a value are ordered by person, so the people counts at a limit are the same from run to run.

Outputs (in the current dir):

- `abnormality_estimation.txt` (`--ab_ranges`): every threshold's limits, label counts and H/L percentiles, for reviewing a limit in the data environment only: it has counts under 5 and ungated values, so the WDL doesn't export it
- `abnormality_estimation.table.tsv` (`--ab_table`): the compact table

```
ID       LOW_LIMIT  HIGH_LIMIT  LOW_PROBLEM  HIGH_PROBLEM  people  low_people  high_people  NAME
3000963  117        167         ...          ...           ...     ...         ...          Hemoglobin [Mass/volume] in Blood
```

## posneg

Tally of the free texts the hand-reviewed pos/neg table [`pos_text_mapping.tsv`](/src/kanta/engine/data/pos_text_mapping.tsv) can map.

### Main

**`kanta.learn.posneg`**: counts rows and people per key of the table: texts containing pos/neg over all tests (OMOP `*`), and texts containing `+` per test with an OMOP concept (not `NA` or `0`). Keys under 5 people are left out. Run by the WDL's `learn` task after each engine run. It doesn't compare anything: the `/update-posneg` skill reads the tally against the committed table, asks about the new keys and refreshes the counts.

```
python -m kanta.learn.posneg [<engine_output>.parquet] [--out DIR] [--test]
```

Writes `pos_text_tally.tsv`:

```
harmonization_omop::OMOP_ID  MEASUREMENT_FREE_TEXT  DESC                                          COUNT  Npeople
*                            positiivinen           *                                             52000  31000
3011397                      ++                     Hemoglobin [Presence] in Urine by Test strip  9000   7000
```

## ref_ranges

Turns reference-range texts into numeric limits for the engine. Rows whose unit disagrees with their reference range are flagged per OMOP concept by the reference-range audit (`python -m kanta.qc_portal audit`). The engine fills a row's missing limits from the curated table (`src/kanta/engine/data/ref_text_limits.tsv`) right after the minimal step; see the main README.

### Main

**`kanta.learn.ref_text_limits`**: parses each TEST_NAME × reference-text pair into lower/upper limits (plus sex and age when the text gives them). It then checks the limits against the actual values, sexes and ages.
   ```
   python -m kanta.learn.ref_text_limits [--input <engine_output>.parquet] [--out DIR] [--min-n 1000] [--test]
   ```
   Writes one file, `ref_text_tally.tsv`: per pair with >= `--min-n` rows and >= `--min-people` people, the parse (limits, status, sex/age, failed checks), the checks and their evidence (value and age quantiles; % of values below/inside/above the limits, % women, % of ages inside):
   ```
   test_name  ref_text      n       people  lower  upper  status  flags  value_check  pct_below  pct_in  pct_above  v_p50  pct_f
   p-krea     50-90 umol/l  120000  31000   50.0   90.0   range          value_ok     4          81      15         74     100
   ```
   Every number follows the people rule (the file leaves the data side; the WDL scans it): a share is `BELOW_THRESHOLD` when its part or its rest has 1-4 people (the three value shares together), quantiles when fewer than 20 people are behind them. The row-level files it counts people from stay in `--tmp`. It doesn't read the engine's table: the `/update-ref` skill compares the tally with `ref_text_limits.tsv`, asks about each new, changed or undecided pair (the checks are the proposal) and writes `use` (yes / no / empty = undecided), the overrides and `NOTES`. The key (`ref_key`) is in `kanta.engine.reference_data`, shared with the engine; the script needs the kanta environment (the Docker image has it).

   Run on a `--test` engine output (or with a low `--min-n`) only to check the loop: its checks run on few rows.

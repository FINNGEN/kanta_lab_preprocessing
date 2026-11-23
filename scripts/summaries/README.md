# summaries

Shareable summary tables per TEST_NAME × unit (the unit after primary injection). Every row has more than `--min-subjects` people.

## Main

**`summaries.py`**: a Python/duckdb port of `old/summaries.R`. The WDL's `summaries` task runs it after each engine run (only this script goes into the Docker image, not `results/` or `old/`). `summaryReference` uses the engine's limit columns, so it includes the limits filled from the reference text.

```
python3 summaries.py [--input <engine_output>.parquet] [--out DIR] [--min-subjects 5] [--test]
```

`--input` defaults to the most recent engine run in `/mnt/disks/data/kanta/engine` (latest date in the folder name, e.g. `kanta_R15_dev_2026_11_06/kanta_R15_dev_2026_11_06.parquet`).

Writes these tables (examples in `results/`):

- `summaryTest`
- `summaryUnitSource`
- `summaryValuesSource`
- `summaryValues` (deciles)
- `summaryOutcomes`
- `summaryReference`

```
TEST_NAME                  MEASUREMENT_UNIT  n_records  n_subjects
!pak.maitoigavasta-aineet  %                 131        130
```

## Other

- `results/`: the output of the last run
- `old/`: the original R script and its TODO

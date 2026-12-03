# summaries

Shareable summary tables per TEST_NAME × unit (the unit after primary injection). Every row has more than `--min-subjects` people.

`summaryOutcomes` and `summaryReference` are also masked against back-calculation: the records of a test × unit that
are not in their published rows (`summaryTest`'s `n_records` minus the published ones: no outcome, no range or no
age/sex, or a category with too few people) must cover nobody or more than `--min-subjects` people; where they don't,
the smallest published category is dropped too. The unmasked tables stay in `--out-cache` (not for export). The two
source tables are not masked: their leftover only tells how records were processed. `unit_source` is `Source`,
`Extracted` (unit read from the free text) or `PrimaryInjection`.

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

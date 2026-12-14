# report

Reports built from an engine run: counts and their change between releases, the shareable summaries, the unit-rule
review and the Service Provider names. The WDL runs each after the engine.

## counts

Per-OMOP counts of the engine output, and comparisons between releases. The pos/neg free-text tallies are in `../posneg/`.

### Main

**`kanta.report.counts count`**: counts the non-NA values (`-c`), zeros (`-b`), TRUEs (`-t`) and rows where at least one of a group of columns is non-NA (`-a NAME=COL1|COL2`, e.g. a lower or an upper reference limit) per OMOP ID, plus distinct people. Run it on a `_RELEASE.parquet` (release column names, real nulls). A column the input lacks counts as all missing, so two releases' tables keep the same columns.

```
python -m kanta.report.counts count <release>.parquet -c MEASUREMENT_VALUE_CLEANED,REFERENCE_RANGE_LOW_VALUE -b QC_PASS -a 'REFERENCE_RANGE=REFERENCE_RANGE_LOW_VALUE|REFERENCE_RANGE_HIGH_VALUE' -o out/ [-p kanta] [--top-n 10] [--test]
```

Writes `out/<prefix>_omop_analysis.md` and `.tsv`:

```
NAME     FINNGENID  MEASUREMENT_VALUE_COUNT  ...
ALL      450000     250000000
3000963  400000     12000000
```

### Utils

- **`kanta.report.counts compare`**: compares two releases' counts. `--new` / `--old` take `count` TSVs, or the `_RELEASE.parquet` files themselves: each is then counted first (values, outcomes, failed QC, rows with a reference limit) into `new_`/`old_<parquet name>_omop_analysis.tsv` in the current folder, reused while newer than the parquet (`--force` to recount). The WDL's `release_counts` task runs it when `engine.old_release_parquet` is given. It writes:
  - `relative_change.tsv`: per OMOP ID (new release's IDs) and column, the new count (`_COUNT`) and new / old (`_RATIO`);
  - `relative_change_histograms.png`: per column, the ratios (histogram, with mean/median and `from 0` / `to 0`: the OMOP IDs whose count went from 0 to > 0, or the other way) and old vs new counts (scatter; `from 0` orange on the left edge, `to 0` purple on the bottom edge); a box at the top gives the OMOP IDs that appeared / disappeared;
  - `appeared_omop_ids.tsv` / `disappeared_omop_ids.tsv`.
  ```
  python -m kanta.report.counts compare --new <new>_RELEASE.parquet --old <old>_RELEASE.parquet
  ```

## summaries

Shareable summary tables per TEST_NAME × unit (the unit after primary injection). Every row has more than `--min-subjects` people.

`summaryOutcomes` and `summaryReference` are also masked against back-calculation: the records of a test × unit that
are not in their published rows (`summaryTest`'s `n_records` minus the published ones: no outcome, no range or no
age/sex, or a category with too few people) must cover nobody or more than `--min-subjects` people; where they don't,
the smallest published category is dropped too. The unmasked tables stay in `--out-cache` (not for export). The two
source tables are not masked: their leftover only tells how records were processed. `unit_source` is `Source`,
`Extracted` (unit read from the free text) or `PrimaryInjection`.

### Main

**`kanta.report.summaries`**: a Python/duckdb port of `old/summaries.R`. The WDL's `summaries` task runs it after each engine run (only this script goes into the Docker image, not `results/` or `old/`). `summaryReference` uses the engine's limit columns, so it includes the limits filled from the reference text. Each mean is published only when more than `--min-subjects` people have that limit and it is on at least `--min-limit-share` (default 0.1) of the bin's records with a limit, so a one-sided test (HDL, vitamin D, eGFR) gets no mean for the few stray limits on its other side; a bin with neither mean is left out.

```
python -m kanta.report.summaries [--input <engine_output>.parquet] [--out DIR] [--min-subjects 5] [--test]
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

### Other

- `results/`: the output of the last run
- `old/`: the original R script and its TODO

## units

Review of the engine's global unit rules: [`unit_mapping.txt`](/src/kanta/engine/data/unit_mapping.txt) (exact
spellings) and `UNIT_REPLACEMENTS` in [`config.py`](/src/kanta/config.py) (regexes, applied only to what the mapping
didn't match). Test-specific unit decisions are not here: they are secondary injection, in the harmonisation table.

### Main

**`kanta.report.unit_review`**: `unit_mapping.txt` rule by rule, with what each rule changed in an engine run. The
WDL's `unit_review` task runs it after each engine run; `release` publishes it as
`<release>_unit_mapping_review.tsv`, next to `<release>_unit_lookup.tsv`.

```
python -m kanta.report.unit_review [--input <engine_output>.parquet] [--unit-mapping FILE] [--out FILE]
                               [--top 5] [--min-people 5] [--drop-below-threshold] [--test]
```

`--input` defaults to the most recent engine run in `/mnt/disks/data/kanta/engine`; `--unit-mapping` to the
installed kanta's `unit_mapping.txt` (pass the run's if it differs); the output to `<prefix>_unit_mapping_review.tsv`
in the run folder. It needs only the main output: each distinct unit as sent (`source::MEASUREMENT_UNIT`) goes through
the engine's own unit cleaning (`fix_unit.describe_units`), which depends on the spelling alone.

Every row of `unit_mapping.txt`, in order, with its four columns (`OLD_UNIT`, `MEASUREMENT_UNIT`, `SOURCE`, `NOTES`),
plus:

| Column | |
|---|---|
| `n_records`, `n_people` | rows the rule changed in the run, and the people behind them (`0`: the rule never fired) |
| `share_harmonised` | % of those rows that end up with an OMOP ID (not `NA` / `0`) |
| `n_tests`, `tests` | test names of those rows: how many, and the top ones as `name share% (people)` |
| `n_omops`, `omops` | OMOP IDs of those rows (after harmonisation), the same way, with the concept name |

Then the spellings only the regexes changed, one row per stripped → cleaned pair, with `SOURCE` `UNIT_REPLACEMENTS`
(and, if the run used a different mapping file, its changes with `SOURCE` `unit_map, not in this file`).

Example (fictitious numbers):

```
OLD_UNIT  MEASUREMENT_UNIT  SOURCE  n_records  n_people  share_harmonised  n_tests  tests                          n_omops  omops
10e9/l    e9/l              regex   1200       800       97.5              6        b-leuk 60.0% (500); ...        3        3000905 Leukocytes ... 60.0% (500); ...
```

`OLD_UNIT` is the unit after character stripping (`config.UNIT_STRIP_CHARS`, lower case), the key the mapping matches
on: raw spellings that strip alike (`INR`, `INR_______`) are one row. The raw spellings are in the run's
`_unit_lookup.tsv` (one row per raw spelling of >= 5 people, with what stripping, the mapping and the regexes made of
it).

What to look at:
- `n_records` 0: a dead rule (or a spelling this run doesn't have);
- low `share_harmonised`: the rule sends rows to test x unit pairs the harmonisation table doesn't know (a wrong
  rule, or a missing table row);
- many tests with unrelated OMOP IDs: is the rule really true for every test?
- `UNIT_REPLACEMENTS` rows: spellings only a regex catches; a right one can be added to `unit_mapping.txt` as an
  exact row (`SOURCE` `regex`), a wrong one points to a regex to fix.

Privacy: totals of fewer than `--min-people` people are written as `BELOW_THRESHOLD`, and tests / OMOP IDs with fewer
are left out of the lists. `--drop-below-threshold` (used by the WDL) also leaves out the appended spellings under the
threshold, as `_unit_lookup.tsv` does; the mapping rows stay, their spellings being in the repo. Shares are not
secondary-suppressed: the output is for review, not for publishing.

## sp_names

The Service Provider rule itself is `kanta.sp` (`Labels`): change it there only; the QC portal and
`scripts/analysis/regions/region_people.py` use the same rule (the portal imports it, region_people reads this table).

**`kanta.report.sp_names`**: names each SP the way the QC reports do (the QC portal imports `kanta.sp.Labels`, so the names agree everywhere). An SP is named after its top coding-system organisation (`CODING_SYSTEM_MAP`). If that organisation has no maakunta of its own (a private company such as Fimlab, a lab serving several regions such as NordLab) and the SP has a region, the SP is named after the region instead (e.g. `Pirkanmaa`). The region is the top maakunta among the regional rows, which must be at least `--region-min` (5%) of the SP's rows with an organisation. The script writes `kanta_sp_names.tsv`, one row per SP with an organisation: `name`, `label` (the name as the reports print it, plus the pseudonym's last 6 characters), `named_after` (organisation / region / oid), `top_org` and its share, `maakunta`, `pct_maakunta`, `pct_regional`, and `n_org_rows`. The file holds pseudonyms and row counts, so it stays on the data side. It is one group-by over the engine output, and `wdl/engine.wdl` runs it (task `sp_names`, output `service_provider_names`). To use the pipeline's table in the reports instead of counting again, pass `sp_qc.py --sp-names kanta_sp_names.tsv` (and the same to `qc_portal.py`).
```
python -m kanta.report.sp_names [--input <engine_output>.parquet] [--out DIR]
```

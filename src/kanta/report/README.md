# report

Reports built from an engine run: what changed since the earlier run, the shareable summaries and the unit-rule
review. The WDL's `report` task runs all three after the engine.

## release_diff

What changed between two engine runs on the same input, and why, in one self-contained HTML report (figures and tables
embedded; in the WDL's `report` task, against `engine.old_engine_parquet`, with its `<run>_errors.parquet` next to it unless
`engine.old_errors_parquet` is given):

1. **Overview**: rows, people, errors by reason.
2. **OMOP concepts** (what): per concept people, rows, and rows with a value, a unit, a harmonised value, an outcome,
   an imputed outcome, a reference limit, and rows failing QC; old vs new (a scatter per measure that changed),
   concepts that appeared or disappeared, the largest changes.
3. **Mapping** (why): per test × unit after primary injection, its OMOP concept, cleaned unit, harmonised unit and
   conversion factor, and which of them changed, with the rows they cover.
4. **Reference limits**: rows by limit source and kind (low and high, low only, ...), the tests whose limit rows
   changed, high limits of 0 under a positive low one.
5. **Verdict**: row by row (joined on `ROWID`), every output column: per field the rows and tests that changed. For test
   sets: a run above `--rows-limit` (5M rows) gets the aggregated sections only. With `--expect` / `--expect-tests` (an
   engine change against its plan, `/engine-change`) every other change is unexpected: exit 1, or 2 when the runs can't
   be checked row by row. The WDL runs without them.

```
python -m kanta.report.release_diff --old <old>.parquet --new <new>.parquet [--old-errors F] [--new-errors F] [--out DIR] [--prefix NAME] [--test]
                                 [--expect FIELDS|none] [--expect-tests TESTS] [--rows-limit N]
```

The errors files default to `<prefix>_errors.parquet` next to each run. Two `_RELEASE` files work too, without the
mapping, limits and verdict sections (the release has no post-injection unit, conversion factor or limit source). The HTML
is `<prefix>_release_diff.html` (default prefix: the `--new` file's name). Next to it: its figures as PNGs,
`omop_counts.tsv`, `pairs.tsv` (the changed pairs) and `summary.json`. Counts per concept
and test, some of few people: the report stays in the secure environment.

## summaries

Shareable summary tables per TEST_NAME × unit (the unit after primary injection). Every row has more than `MIN_N`
(`kanta.privacy`, 5) people: more than, not at least, as in the original `summaries.R` the harmonisation side was
built on.

`summaryOutcomes` and `summaryReference` are also masked against back-calculation: the records of a test × unit that
are not in their published rows (`summaryTest`'s `n_records` minus the published ones: no outcome, no range or no
age/sex, or a category with too few people) must cover nobody or more than `MIN_N` people; where they don't,
the smallest published category is dropped too. The unmasked tables stay in `--out-cache` (not for export). The two
source tables are not masked: their leftover only tells how records were processed. `unit_source` is `Source`,
`Extracted` (unit read from the free text) or `PrimaryInjection`.

`upstreamSettings.yaml`, next to the tables, holds the settings behind them for kanta_lab_harmonisation_public: the
people threshold of every table (`n_subjects_summary_threshold`: rows with more than this many people;
`n_subjects_values_threshold`: summaryValues' 60), `--min-limit-share`, `--adult-age`, the masked tables, and the
unit injection the engine used: commit, sha256 and settings of the injection results in the refs lock
(`n_records_unit_injection_threshold` is its `min_count`), the sha256 of the pos/neg table summaryPosNeg
read with its number of texts with a value, and the freeze dates of the tables the summaries depend on (`frozen_from`; a
run with one of them not frozen logs a warning). The
summaries are frozen for the OMOP mapping, so they record what they were built with rather than compare it with an
engine run's tables.

### Main

**`kanta.report.summaries`**: a Python/duckdb port of the original `summaries.R`. The WDL's `report` task runs it after each engine run. `summaryReference` uses the engine's limit columns, so it includes the limits filled from the reference text. Each side (low, high) of a test × unit × bin has its own median, over the side's records (the smallest limit with at least half of them at or below it, so always a limit some lab used; rounded to 2 decimals, below 0.1 to 2 significant digits), and its own `n_records_<side>` and `n_subjects_<side>`: the records and people behind that median. A side is published only when more than `MIN_N` people have that limit and it is on at least `--min-limit-share` (default 0.1) of the bin's records with a limit, so a one-sided test (HDL, vitamin D, eGFR) gets no median for the few stray limits on its other side; otherwise its three cells are blank, and a bin with neither side is left out. There are no row totals: with a total of people next to each side's people, the people with only one side could be computed. Each side is masked against `summaryTest` on its own; a masked side loses its median and counts together.

```
python -m kanta.report.summaries [--input <engine_output>.parquet] [--out DIR] [--test]
```

`--input` defaults to the most recent engine run in `$KANTA_DATA_ROOT/engine` (`kanta.config`; latest date in the folder name, e.g. `kanta_R15_dev_2026_11_06/kanta_R15_dev_2026_11_06.parquet`).

Writes these tables (the published ones are in `published/summaries/`):

- `summaryTest`
- `summaryUnitSource`
- `summaryValuesSource`
- `summaryValues` (deciles)
- `summaryOutcomes`
- `summaryReference`
- `summaryPosNeg` (results given as a pos / neg reading)

```
TEST_NAME                  MEASUREMENT_UNIT  n_records  n_subjects
!pak.maitoigavasta-aineet  %                 131        130
```

## units

Review of the engine's global unit rules: [`unit_mapping.txt`](/src/kanta/engine/data/unit_mapping.txt) (exact
spellings) and `UNIT_REPLACEMENTS` in [`config.py`](/src/kanta/config.py) (regexes, applied only to what the mapping
didn't match). Test-specific unit decisions are not here: they are secondary injection, in the harmonisation table.

### Main

**`kanta.report.unit_review`**: `unit_mapping.txt` rule by rule, with what each rule changed in an engine run. The
WDL's `report` task runs it after each engine run; `release` publishes it as
`<release>_unit_mapping_review.tsv`, next to `<release>_unit_lookup.tsv`.

```
python -m kanta.report.unit_review [--input <engine_output>.parquet] [--unit-mapping FILE] [--out FILE]
                               [--top 5] [--drop-below-threshold] [--test]
```

`--input` defaults to the most recent engine run in `$KANTA_DATA_ROOT/engine`; `--unit-mapping` to the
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

Privacy: totals of fewer than `MIN_N` (`kanta.privacy`, 5) people are written as `BELOW_THRESHOLD`, and tests / OMOP IDs with fewer
are left out of the lists. `--drop-below-threshold` (used by the WDL) also leaves out the appended spellings under the
threshold, as `_unit_lookup.tsv` does; the mapping rows stay, their spellings being in the repo. Shares are not
secondary-suppressed: the output is for review, not for publishing.

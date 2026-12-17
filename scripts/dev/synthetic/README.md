# synthetic

A synthetic Kanta lab dataset built from the published aggregate summaries (`published/summaries/`), to test
the engine without the real data. Nothing in it comes from individual-level records: every value is drawn from the
summaries.

Use it to validate an engine change at three levels:

| Level | What | When |
|---|---|---|
| Golden tests | `tests/` (`pytest`) | basic behaviour, always |
| Small set | `make_synthetic.py` (`--sizing log`, ~400k rows) | every engine change |
| Full set | `make_synthetic.py --sizing scaled` (~3.4M rows, scaled from the real counts) | big changes |

Run the engine on the set's `synthetic.parquet` before and after the change and compare the two runs with
`compare_runs.py`.

## Main

**`make_synthetic.py`**: builds the set in the raw intake format, and with `--run-intake` also runs
`python -m kanta.intake` on it.

```
python3 make_synthetic.py [--sizing log|scaled] [--out DIR] [--run-intake] [--force] [--test]
```

- One row group per (TEST_NAME, MEASUREMENT_UNIT) pair in the summaries, plus `--rows-min` rows for every pair of the
  harmonisation table that is missing from them, so every table row the engine could hit gets exercised.
- `--sizing log` (default): `--rows-min`..`--rows-max` rows per pair on a log scale of the real counts.
  `--sizing scaled`: rows scaled from each pair's real record count (`--knee`, `--scale-low`, `--scale-high`).
- People come from one pool (`--people`) with a per-person activity weight, so the same people recur across tests.
- Each pair's categories (value present or extracted, unit injected, reference range, outcome, sex and age bin) are
  split in the real proportions, so the synthetic summaries reproduce the published ones:

  | Summary | Drives |
  |---|---|
  | `summaryValues` | the value distribution (through the deciles) |
  | `summaryValuesSource` | the share of rows with a value, and of values given only in the free text |
  | `summaryUnitSource` | the share of rows whose unit came from primary injection (written with no unit) |
  | `summaryOutcomes` | the outcome mix |
  | `summaryReference` | the sex and age bins and the reference limits |

- Some raw-looking noise is added back (`--noise-rate`): upper-case names and units, old unit spellings.
- **Privacy traps**: a few tests with only 2–4 people, listed in `<out>/privacy_traps.tsv`. Nothing downstream may
  ever publish them: check that they don't come out of any summary, report or portal built on the set.
- `--tests`, `--max-pairs` and `--test` make small sets for quick checks.

Writes into `--out`:

- `raw/main.txt.gz`, `raw/freetext.txt.gz`, `raw/pheno.txt.gz`, `raw/source_list.tsv`: the intake inputs
- `manifest.tsv`: per pair, the rows, the people and the parameters used
- `privacy_traps.tsv`: the planted small groups
- `synthetic.parquet`: the engine input (with `--run-intake`)

**`compare_runs.py`**: compares two engine runs on the same input, per (test, unit) pair: OMOP id gained, lost or
changed, unit fix, harmonised value, conversion and unit, QC and imputed outcome. Writes `<out>/pairs.tsv` and prints
a summary.

```
python3 compare_runs.py <old>.parquet <new>.parquet [--out DIR] [--mode auto|rows|pairs] [--expect FIELDS|none] [--expect-tests TESTS]
```

`--expect` lists the fields allowed to change (`none`: nothing may change, e.g. a refactor) and `--expect-tests` the
tests; any other change is reported as unexpected in `summary.json` and the exit code is 1 (`/engine-change` uses it).

`rows` joins the two outputs row by row (small inputs); `pairs` uses group-bys only, so it is safe on a full run;
`auto` (default) picks by size. On real data, `pairs.tsv` lists test names with row counts: it stays in the data
environment.

## Other

**`check_coherence.py`**: checks that a set reproduces the summaries it was built from. Run `summaries.py` on the
engine output of the set, then compare it with the published summaries: coverage, records per person, outcome and
value-source mix, deciles, each by pair size.

```
python3 check_coherence.py --synthetic <summaries.py output on the synthetic run> [--real DIR]
```

## Example

```
python3 make_synthetic.py --out <set> --run-intake
python -m kanta.engine --input-file <set>/synthetic.parquet --output-prefix <set>/engine_baseline/synthetic
# change the engine
python -m kanta.engine --input-file <set>/synthetic.parquet --output-prefix <set>/engine_new/synthetic
python3 compare_runs.py <set>/engine_baseline/synthetic.parquet <set>/engine_new/synthetic.parquet
```

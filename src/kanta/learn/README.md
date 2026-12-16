# learn

Tables the engine reads, learned from an engine run. Each runs after the engine (the WDL tasks named below) and
writes a proposed table: a person reviews it and commits it into `src/kanta/engine/data/` for the next run. None of
them writes into `engine/data` itself.

**Privacy.** The tables are committed, so every row covers at least `kanta.privacy.MIN_N` (5) people, and each table
carries that people count so `python -m kanta.privacy scan` checks it: each WDL task scans its tables and fails on a
finding, and CI scans the committed ones (`tests/test_privacy_scan.py`, which also requires the people column). A
change to a learner is run on synthetic data with privacy traps first (`/learn-update`, step 0).

**Input.** Each learner reads the latest engine run by default (`kanta.runs.latest_engine_output`: the run folder with
the latest date under `$KANTA_DATA_ROOT/engine/`; abnormality its `_RELEASE` parquet, the others the main output).
Pass the input to use another run.

## abnormality

Estimates per-OMOP low/high abnormality limits from the `H/HH/L/LL` flags in the engine output.

### Main

**`kanta.learn.abnormality`**: for each OMOP ID, sorts values and walks in from each end until the share of abnormal flags drops below each `--thresholds` value (low side: L, LL, A, AA; high side: H, HH, A, AA; out of all flagged rows). It also reports the 5th/95th percentile of the H and L values.

People gates: a concept seen in fewer than 5 people is left out. A limit is one row's value, so it is kept only when at least 5 people have values at or beyond it, counted during the walk over every row (labelled or not; rows without a FINNGENID count as nobody); otherwise that side has no limit (`-inf` / `inf`, `BELOW_THRESHOLD` in the detailed file). `people` (the concept), `low_people` and `high_people` (at or beyond each limit, empty without one) go into the table.

```
python -m kanta.learn.abnormality [--parquet_file <run>_RELEASE.parquet] [--thresholds 0.9 0.95 0.99] [--min-count 5] [--test]
```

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

**`kanta.learn.posneg`**: counts rows and people per key of the table: texts containing pos/neg over all tests (OMOP `*`), and texts containing `+` per test with an OMOP concept (not `NA` or `0`). Keys under 5 people are left out. Run by the WDL's `pos_tables` task after each engine run. It doesn't compare anything: the `/update-posneg` skill reads the tally against the committed table, asks about the new keys and refreshes the counts.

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
   Writes `ref_text_table.tsv`, `ref_text_table_LIMITS.tsv` (every pair, with `approved` and the limits in use: the columns that may be committed), `ref_text_table_LIMITS_FULL.tsv` (the same pairs with every statistic and check, for review in the data environment only: never commit it), `ref_text_table_UNDECIDED.tsv` (not approved, a decision could bring them in) and `ref_text_table_REJECTED.tsv` (out for good: `use` = no, or no limit in the text):
   ```
   test_name  ref_text     n       people  lower  upper  status  sex_text  flags  approved
   p-krea     50-90 umol/l 120000  31000   50     90     range   F                yes
   ```
   Each run is reconciled with the curated table the engine uses (`kanta.config.REF_TEXT_LIMITS_FILE`, the `--curated` default): manual columns carried over, `NEW_ENTRY` / `PARSE_CHANGED` / `NOT_SEEN` marked. It never writes the table: review UNDECIDED, edit the manual columns (`use` yes/no, `lower_override`, `upper_override`, `NOTES`) in the LIMITS output and copy it over the table by hand (check it with `python -m kanta.privacy scan` first; commit it on its own). A pair is approved when parsed with no failed check, or with `use` = yes or an override; `use` = no keeps it out. The engine recomputes the approval when it loads the table (and refreshes the stored `approved` column), so a hand edit of `use` counts at once. The key (`ref_key`) and the rule (`approve`) are in `kanta.engine.reference_data`, shared with the engine; the script needs the kanta environment (the Docker image has it).

   Run on a `--test` engine output (or with a low `--min-n`) only to check the loop: its checks run on few rows, so don't copy that LIMITS output into the engine.

## coding_system_map

Coding system (OID) -> organisation and maakunta, from THL's sote register (`kanta.refs`: `src/kanta/refs/data/sote.txt.gz`, municipality tables next to it).

**`kanta.learn.coding_system_map`**: maps each `CODING_SYSTEM` OID of an engine output to its organisation and region using `sote.txt.gz`.
- **Counts:** one pass over the engine output counts rows per coding system and the people (`FINNGENID`) seen in each, in two stages (coding system × person first). Only coding systems seen in at least `kanta.privacy.MIN_N` (5) people are kept: the table is committed. Nothing is cached. A dropped OID is still named by the engine when another OID of its organisation is listed (the organisation-code fallback).
- **Lookup order:** national code lists and `NA` have no organisation. CGI-hosted systems are decoded to their customer's Y-tunnus (customers that don't decode are `cgi_undecoded`). The org code is then looked up as the exact register unit (`node`), then the `<code>.10.0` entry (`org_root`), then the register's `A:Y-Tunnus` column (`ytunnus`), then a short manual list (`manual`). The name is the organisation's register `LongName`; for a `node` hit the unit's name goes in `unit_name`.
- **Region:** an organisation gets one only if it is public, is not a lab serving several regions (NordLab, ISLAB), and its municipality maps to a maakunta.
- **Output:** `<out>/coding_system_map.tsv`, one row per coding system. Its only count is `people` per coding system (no row counts, which add up to totals): rows are in descending row count, and the engine names an OID the table doesn't list after its organisation code's first row. The counts appear only in the log summary. `--out` is a folder (default: the current directory). To update the engine's mapping, copy the table to `src/kanta/engine/data/coding_system_map.tsv` and commit it. That's the table the engine maps `CODING_SYSTEM` with (to `CODING_SYSTEM_MAP`, released as `CODING_SYSTEM_ORG`, and the engine-only `CODING_SYSTEM_MAAKUNTA`).
- **In the pipeline:** `wdl/engine.wdl`'s `extract_regions_limits` task runs it on each engine output, next to the reference-limit extraction, and returns `coding_system_map.tsv` (to commit) for the next release. The register is in the package (`src/kanta/refs/data/sote.txt.gz`, pinned in the refs lock): when THL publishes a new one, take it with `python -m kanta.refs fetch sote`, rerun this learner, and commit both.
```
python -m kanta.learn.coding_system_map [--input <engine_output>.parquet] [--out DIR]
```

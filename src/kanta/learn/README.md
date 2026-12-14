# learn

Tables the engine reads, learned from an engine run. Each runs after the engine (the WDL tasks named below) and
writes a proposed table: a person reviews it and commits it into `src/kanta/engine/data/` for the next run. None of
them writes into `engine/data` itself.

## abnormality

Estimates per-OMOP low/high abnormality limits from the `H/HH/L/LL` flags in the engine output.

### Main

**`kanta.learn.abnormality`**: for each OMOP ID, sorts values and walks in from each end until the share of abnormal flags drops below each `--thresholds` value. It also reports the 5th/95th percentile of the H and L values.

```
python -m kanta.learn.abnormality --parquet_file <engine_output>.parquet [--thresholds 0.9 0.95 0.99] [--min-count 1] [--test]
```

Outputs (in the current dir):

- `abnormality_estimation.txt` (`--ab_ranges`): all thresholds
- `abnormality_estimation.table.tsv` (`--ab_table`): the compact table

```
ID       LOW_LIMIT  HIGH_LIMIT  LOW_PROBLEM  HIGH_PROBLEM  NAME
3000963  117        167         ...          ...           Hemoglobin [Mass/volume] in Blood
```

## posneg

Pos/neg and `+` free-text tallies, to curate the engine's mapping tables.

### Main

**`kanta.learn.posneg`**: tallies the free texts containing pos/neg or `+`, and compares them with the engine's current mapping tables. The output is curated and copied back as `negpos_mapping.tsv` / `kanta_plusplus_abnormality.tsv`. Run by the WDL's `pos_tables` task after each engine run.

```
python -m kanta.learn.posneg <engine_output>.parquet [--test]
```

Writes `pos_neg_summary.tsv` and `plusplus_summary.tsv`, plus `*_pasteable.tsv` versions that are safe to paste into Sheets:

```
MEASUREMENT_FREE_TEXT  extracted::IS_POS  COUNT  ratio_COUNT  Npeople  ratio_Npeople  NOTES
positiivinen           1                  52000  1.04         31000    1.02           NA
```

## ref_ranges

Turns reference-range texts into numeric limits for the engine. Rows whose unit disagrees with their reference range are flagged per OMOP concept by the reference-range audit (`python -m kanta.qc_portal audit`). The engine fills a row's missing limits from the curated table (`src/kanta/engine/data/ref_text_limits.tsv`) right after the minimal step; see the main README.

### Main

**`kanta.learn.ref_text_limits`**: parses each TEST_NAME × reference-text pair into lower/upper limits (plus sex and age when the text gives them). It then checks the limits against the actual values, sexes and ages.
   ```
   python -m kanta.learn.ref_text_limits --input <engine_output>.parquet [--out DIR] [--min-n 1000] [--test]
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
- **Counts:** it first counts the distinct coding systems that have more than `--min-count` rows (default 5) and caches them in `<out>/coding_system_counts.tsv` (`CODING_SYSTEM`, `CODING_SYSTEM_MAP`, `CNT`). When the cache exists the engine output isn't read again; `--force` recounts.
- **Lookup order:** national code lists and `NA` have no organisation. CGI-hosted systems are decoded to their customer's Y-tunnus (customers that don't decode are `cgi_undecoded`). The org code is then looked up as the exact register unit (`node`), then the `<code>.10.0` entry (`org_root`), then the register's `A:Y-Tunnus` column (`ytunnus`), then a short manual list (`manual`). The name is the organisation's register `LongName`; for a `node` hit the unit's name goes in `unit_name`.
- **Region:** an organisation gets one only if it is public, is not a lab serving several regions (NordLab, ISLAB), and its municipality maps to a maakunta.
- **Output:** `<out>/coding_system_map.tsv`, one row per coding system. It has no counts, since it gets committed: rows are in descending row count, and the engine names an OID the table doesn't list after its organisation code's first row. The counts stay in `coding_system_counts.tsv`, on the data side. `--out` is a folder (default: the current directory) and holds the cache too. To update the engine's mapping, copy the table to `src/kanta/engine/data/coding_system_map.tsv` and commit it. That's the table the engine maps `CODING_SYSTEM` with (to `CODING_SYSTEM_MAP`, released as `CODING_SYSTEM_ORG`, and the engine-only `CODING_SYSTEM_MAAKUNTA`).
- **In the pipeline:** `wdl/engine.wdl`'s `extract_regions_limits` task runs it on each engine output, next to the reference-limit extraction, and returns `coding_system_map.tsv` (to commit) and `coding_system_counts.tsv` (data side only, not for the repo) for the next release. The register is in the package (`src/kanta/refs/data/sote.txt.gz`, pinned in the refs lock): when THL publishes a new one, take it with `python -m kanta.refs fetch sote`, rerun this learner, and commit both.
```
python -m kanta.learn.coding_system_map [--input <engine_output>.parquet] [--out DIR] [--min-count 5] [--force]
```

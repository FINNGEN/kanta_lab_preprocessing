# products

Datasets derived from a run and delivered next to it.

## metabolomics

Unpacks the Nightingale metabolomics panel, whose results exist only as free text, into two tables (issue #45).

### Main

**`kanta.products.metabolomics`**: handles the biomarker panel and the risk-score tests:

- S-NGMuut (TEST_ID 11282): split into one row per biomarker
- the 8 risk-score tests (11274–11281): one row per result, with the risk category, risk %, and comparison percentile parsed out

```
python -m kanta.products.metabolomics [--input <engine_output>.parquet] [--out DIR] [--prefix NAME] [--test]
```

Outputs, each name starting with `<prefix>_` (`--prefix`, default: the input file's name without `.parquet`):

- `nightingale_results_metabolomics.tsv.gz`: one row per extracted biomarker, with the Finnish name, the English name, the value and the unit
- `nightingale_results_risks.tsv.gz`: one row per risk-score result

```
… TEST_NAME  RISK_CATEGORY  RISK_PCT  COMPARISON_PERCENTILE  AGE_GROUP  SEX_GROUP  RAW_TEXT  …
… (one row per result; values are kept as raw strings, e.g. ">6.5")
```

## Statements

ROWID → record OID lookup table, a bridge from the lab rows to the statement data ([#67](https://github.com/FINNGEN/kanta_lab_preprocessing/issues/67)).

### Main

**`kanta.products.oid_map`**: the intake drops the record OIDs (`asiakirjaoid`, `merkintaoid`, `entryoid`) and `load_id` / `file_name` in tidyup. Both the assembled and the tidyup parquet keep `_rowid_source`, the row's position in the assembled file. The script joins the two files on it, so each ROWID gets its OIDs back. The engine doesn't change ROWID, so the table joins on `ROWID` to the tidyup, engine and release outputs alike.

```
python -m kanta.products.oid_map --assembled <x>_assembled.parquet --tidyup <x>.parquet [--output out.parquet] [--batch-size 10000000] [--test]
```

The intake WDL (`wdl/intake.wdl`) runs it at the end of the `tidyup` task and outputs `<prefix>_oid_map.parquet` as `oid_map`.

Writes `<tidyup name>_oid_map.parquet` (`_oid_map_test.parquet` with `--test`) in the current dir: one row per tidyup row, sorted by `ROWID_SOURCE`:

```
ROWID  ROWID_SOURCE  asiakirjaoid  merkintaoid  entryoid  load_id  file_name
```

- `--tidyup` also takes the engine output (columns `ROWID` / `_rowid_source`). Rows the engine filtered out are then missing.
- The two files must come from the same run, because `_rowid_source` is only meaningful within it. The script checks that every tidyup row finds its assembled row and exits with status 1 otherwise.
- Rows dropped as duplicates in tidyup have no ROWID, so they are not in the table. Their OIDs, possibly from other documents, are in `<x>_duplicates.parquet`, keyed by `_rowid_source`.
- The OIDs are pseudonymised record IDs, so the table needs the same handling as the source data.

#### How it works

`_rowid_source` values are unique and cover 1…N with no gaps (they are the assembled row positions), so the join is an array lookup:

1. **Lookup array**: one pass over the two integer columns of the tidyup file fills `rowid_by_source[_rowid_source] = ROWID`, with 0 for rows not in tidyup. It's int32, so about 1.2 GB for 300M assembled rows, plus a temporary 1-byte-per-row bitmap that catches repeated ROWIDs.
2. **OIDs**: one pass over the assembled OID columns, in batches of `--batch-size` rows (default 10M). Each batch looks up its ROWIDs, keeps the rows that have one and adds them to one zstd parquet. The output is already in `ROWID_SOURCE` order, with no join or sort.

Memory is the array plus one batch of OID strings.

#### Test mode

`--test` writes only the first 100k assembled rows, in batches of 25k. Pass 1 still reads the whole tidyup file in big batches, because those 100k source rows are spread across all of it. Pass 1 is the slow part.

The log prints progress for both passes and a summary:

- source rows not in tidyup (duplicates)
- unmatched rows (should be 0)
- repeated ROWID / ROWID_SOURCE (should be 0)
- null/`NA` counts per OID column

The helpers that select kanta rows by OID (`oid_select.py`, `oid_shapes.py`, `oid_key_check.py`) are kept
locally, outside the repository, until the R12 statements can be linked to R15 rows (#67).

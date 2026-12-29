# KANTA LAB values preprocessing & QC

Based on Kira Detrois' [existing repo](https://github.com/detroiki/kanta_lab).

## Requirements

Python >= 3.12. The dependencies are declared in `pyproject.toml` and pinned in `uv.lock`, managed with
[uv](https://docs.astral.sh/uv/).

Run the pipeline and the scripts through `uv run`. The simplest way, from inside the repo (the first run builds a
`.venv/` in the repo):

```bash
uv run python -m kanta.engine --input-file <intake output>.parquet
```

To keep the venv outside the repo and run from any folder (adjust the paths):

```bash
UV_PROJECT_ENVIRONMENT=$HOME/.venvs/kanta uv run --locked --project $HOME/Projects/kanta_lab_preprocessing python -m kanta.engine --input-file <intake output>.parquet
```

Shortcut, in `~/.bashrc`:

```bash
alias kpy='UV_PROJECT_ENVIRONMENT=$HOME/.venvs/kanta uv run --locked --project $HOME/Projects/kanta_lab_preprocessing python'
```
This alias also runs every other step of the package, and the dev / analysis scripts:
```bash
kpy -m kanta.intake ...
kpy -m kanta.engine ...
kpy -m kanta.report.summaries ...      # any kanta.<package>.<module> (see Repository layout)
kpy -m kanta.qc_portal run ...
kpy scripts/<dev|analysis>/<folder>/<script>.py ...
```
Scripts find the data under `/mnt/disks/data/kanta` (engine runs in `engine/`, the latest run being the default input).
If your data is elsewhere, set `KANTA_DATA_ROOT` in your shell (e.g. `export KANTA_DATA_ROOT=/your/data/kanta` in
`~/.bashrc`); nothing in the repository needs to change.

## Repository layout

Everything that runs in the pipeline or is reused lives in the `kanta` package (`src/kanta/`); the WDLs and the Docker
image only use the package (`python -m kanta.<...>`).

| Where | What | Run |
|---|---|---|
| `kanta.config`, `kanta.runs` | every path (data root `KANTA_DATA_ROOT`, engine runs, reference files); finding the latest engine run, duckdb setup | |
| `kanta.privacy` | the people gating for anything published (≥ 5 people, secondary suppression, shares), and the scan of files before they are committed | `python -m kanta.privacy scan [paths]` |
| `kanta.sp` | the Service Provider rule: name and region of each SP | |
| `kanta.intake`, `kanta.engine` | the pipeline (below); `engine/data/` holds the tables the engine reads | `python -m kanta.intake`, `python -m kanta.engine` |
| `kanta.refs` | the only code that downloads external data (injection results, harmonisation table, THL lab list, SOTE register, municipalities), pinned in `refs/refs.lock.tsv`; builds the organisation codes (`org_codes.tsv.gz`) from the register | `python -m kanta.refs verify\|check\|fetch\|freeze` |
| `kanta.learn` | tables the engine reads, learned from a run: the abnormality limits, and the tallies the review skills read (pos/neg texts, reference-text limits) | WDL task `learn` |
| `kanta.report` | the summaries for the OMOP mapping, the release diff, the unit-rule review | WDL task `report` |
| `kanta.products` | datasets delivered with a run (metabolomics, OID map) | WDL tasks `products`, `intake.tidyup` |
| `kanta.qc_portal` | value QC by Service Provider, the reference-range audit and the static portal | `python -m kanta.qc_portal run`, WDL task `portal` |
| `published/` | what has left the secure environment (aggregates only): `published/summaries/` | |
| `scripts/dev/`, `scripts/analysis/` | dev tooling (synthetic data, the commit-rule check) and research; never imported, never in a WDL | |

Dependencies point one way, and `tests/test_layers.py` checks it: `scripts/` → `kanta`, never back; `learn`, `report`,
`products`, `qc_portal` and `refs` never import each other; they and the pipeline share code only through the core
(`config`, `runs`, `privacy`, `sp`, `log_utils`, `refs.lock`) and the engine's reference tables; the
skills' code (`.claude/skills/`) imports only the core. Steps pass results to each other as files.

### Tests and checks

| Check | What | When |
|---|---|---|
| `pytest tests` | `test_e2e` (the `kanta.intake` and `kanta.engine` commands: the wide net's synthetic rows compared with its `output_GOLDEN.json` column by column, plus asserted mock rows), unit tests, `test_layers` (the dependency rule), `test_structure` (paths, commands, WDL inputs, refs vs lock), `test_privacy_scan` (`published/` and the package's `data/` folders) | CI on every push and PR; before every commit |
| `pytest <test> --update-goldens` | the only way to write a golden: prints the column diff, rewrites the file, reports the test as skipped | after the diff is approved; commit the golden on its own (`goldens: <reason>`) |
| `python -m kanta.privacy scan [paths]` | counts under 5 in tables, JSON and pages, reported by position only | before committing anything derived from data |
| `.githooks/pre-commit` | on the staged versions: the commit rule below (`check_commits.py --staged`; merge commits skipped), then the privacy scan of files in `published/` and the package's `data/` folders; blocks the commit on a finding | every commit, once turned on per clone: `git config core.hooksPath .githooks` |
| `.gitattributes` (`*.gz diff=gz`) | `git diff` / `git log -p` show the gzipped tables (`org_codes.tsv.gz`, `sote.txt.gz`) as text | once per clone: `git config diff.gz.textconv zcat` |
| `scripts/dev/check_commits.py` | goldens and data tables (`src/kanta/**/data/`, the refs lock, `published/`) change only in commits of their own (a new file may come with its code) | CI (`commit_rules`); the pre-commit hook (`--staged`) |
| `python -m kanta.report.release_diff --expect <fields>` | an engine change against its plan on synthetic data: exit 1 on any other change | every engine change |

Agents read `AGENTS.md` and a folder's own (`src/kanta/engine/`, `src/kanta/learn/`, `src/kanta/qc_portal/`);
Claude Code's skills, hooks and protected files are in `.claude/`. Personal setup goes in `CLAUDE.local.md` and
`.claude/settings.local.json` (not in git).

## Output

The pipeline produces one main file, the engine output (`<prefix>.parquet`; in the WDL `<release_name>.parquet`, e.g.
`kanta_R15_dev_2026_11_05.parquet`). The release file (`<release_name>_RELEASE.parquet`) is a curated subset of
its columns, renamed and typed for external use: in the release, the engine's literal `NA` strings become real
nulls (except for `TEST_NAME`, where an unmapped name is itself informative), and flags become booleans/integers.

N.B. The raw data contains a free-text column (`MEASUREMENT_FREE_TEXT`) that cannot be released, as it may contain
sensitive data. It holds a mix of numeric values, positive/negative results, results against thresholds (e.g.
`<3 ml`) and general notes. Instead of releasing it, the engine extracts from it what can be used, through cleaning
and whitelisting: values (`IS_VALUE_EXTRACTED`), units, outcome texts and positive/negative status.

Columns in engine-output order. **Release name** = the column's name in the release file; `NA` = not in the release.

| Column (engine output) | Release name | Easy Description | Technical Notes |
|---|---|---|---|
| `ROWID` | `ROWID` | Row ID, unique per row | Assigned by the intake after deduplication. Lets you compare rows across the pipeline's outputs (main, errors, release). Only valid within one intake run. |
| `FINNGENID` | `FINNGENID` | Pseudonymised individual ID | |
| `SEX` | `SEX` | Sex of the individual | Joined from the phenotype file in the intake. |
| `EVENT_AGE` | `EVENT_AGE` | Age at the time of the event | |
| `APPROX_EVENT_DATETIME` | `APPROX_EVENT_DATETIME` | Approximate date and time of the event (± two weeks) | Built from `APPROX_EVENT_DAY` and `TIME`; rows whose date can't be parsed are dropped (logged in `_errors.parquet`, `DATE`). Typed as a UTC timestamp in the release. |
| `TEST_ID` | `TEST_ID` | National (THL) or local lab ID of the test | The national ID (`laboratoriotutkimusnimike`) when present, else the local code. |
| `TEST_ID_IS_NATIONAL` | `TEST_ID_IS_NATIONAL` | Whether `TEST_ID` is national | `1` national (THL), `0` local. Boolean in the release. |
| `TEST_NAME_ABBREVIATION` | `TEST_NAME` | Name of the test | The local name, or for national IDs the THL abbreviation from [`thl_lab_id_abbrv_map.txt`](/src/kanta/engine/data/thl_lab_id_abbrv_map.txt) (from [Kuntaliitto - Laboratoriotutkimusnimikkeistö](https://koodistopalvelu.kanta.fi/codeserver/pages/classification-view-page.xhtml?classificationKey=88&versionKey=120)). Stray characters and dashes are cleaned (`ABBREVIATION_*` in the config); the name as sent is in `source::TEST_NAME_ABBREVIATION`. A time point taken from the free text is appended in minutes (`p-gluk-120min`, see [Harmonization](#harmonization)). |
| `MEASUREMENT_VALUE` | `MEASUREMENT_VALUE_CLEANED` | Numeric value, on the scale the lab reported | Filled from the free text when the value column is empty (`IS_VALUE_EXTRACTED`). Not harmonized. |
| `MEASUREMENT_UNIT` | `MEASUREMENT_UNIT_CLEANED` | Unit, cleaned and completed | Cleaned (dictionary + regex), taken from the free text when missing, completed by primary unit injection, then fixed by test name and unit from the harmonisation table [`harmonisationTable.tsv`](/src/kanta/engine/data/harmonisationTable.tsv) (see [the engine's tables](#reference-files)). Each stage is kept: `source::MEASUREMENT_UNIT` (as sent), `cleaned-pre-inj::` and `cleaned-post-inj::MEASUREMENT_UNIT`, and `IS_UNIT_EXTRACTED`; what the cleaning does to each spelling is in `_unit_lookup.tsv`. |
| `IS_VALUE_EXTRACTED` | `IS_VALUE_EXTRACTED` | Value taken from the free text | `1`: the value column was empty and the free text was a number (e.g. `tulos: 4.82 e12/l`). |
| `IS_UNIT_EXTRACTED` | `IS_UNIT_EXTRACTED` | Unit taken from the free text | `1`: the free text after the number was a known unit (in the harmonisation table, or in the unit column with >= 100 records and not a bare number; see [Harmonization](#harmonization)). |
| `harmonization_omop::MEASUREMENT_VALUE` | `MEASUREMENT_VALUE_HARMONIZED` | Value in the OMOP concept's target unit | The value times the factor, or through the formula in `X` (e.g. `(X+23.50)/10.93`, rounded to 2 decimals), given by the row's test name and unit in [`harmonisationTable.tsv`](/src/kanta/engine/data/harmonisationTable.tsv). Only for MAPPED rows with a conversion; `NA` otherwise or when the value isn't numeric. |
| `harmonization_omop::MEASUREMENT_UNIT` | `MEASUREMENT_UNIT_HARMONIZED` | Target unit of the harmonized value | UCUM, as in the harmonisation table (e.g. `g/L`, `10*9/L`, `mm[Hg]`, `1` for INR, pH and specific gravity). |
| `harmonization_omop::IS_UNIT_VALID` | NA | Whether the harmonisation table can convert the unit | The units of its MAPPED rows with a conversion, built when the table is loaded. |
| `harmonization_omop::OMOP_ID` | `OMOP_CONCEPT_ID` | OMOP concept of the test | Looked up by test name and unit in [`harmonisationTable.tsv`](/src/kanta/engine/data/harmonisationTable.tsv). `0`: in the table but not MAPPED (NOT-MAPPED, UNDECIDED, IGNORE, ERROR); `NA`: not in the table. |
| `harmonization_omop::OMOP_NAME` | `OMOP_CONCEPT_NAME` | Name of the OMOP concept | The table's `concept_name`, MAPPED rows only (`NA` otherwise). |
| `harmonization_omop::OMOP_QUANTITY` | `OMOP_QUANTITY` | Quantity of the OMOP mapping | The LOINC property (`has_property`), e.g. substance concentration, mass fraction. |
| `harmonization_omop::MAPPING_STATUS` | NA | Status of the row's mapping | The table's `mapping_status`: MAPPED, NOT-MAPPED, UNDECIDED, IGNORE or `ERROR:<reason>` (tables from before 2026-12 said APPROVED / NOT-APPROVED: read as MAPPED / NOT-MAPPED). |
| `harmonization_omop::GROUP_CONCEPT_ID` | `GROUP_CONCEPT_ID` | LOINC group(s) of the OMOP concept | From the harmonisation table, MAPPED rows only; `;`-joined when the concept is in several groups. |
| `harmonization_omop::GROUP_CONCEPT_NAME` | `GROUP_CONCEPT_NAME` | Name(s) of those LOINC groups | `;`-joined in the same order as `GROUP_CONCEPT_ID`. |
| `harmonization_omop::VOCABULARY_ID` | NA | Vocabulary of the OMOP concept | `LOINC` or `SNOMED` (rarely `CPT4`, `Cancer Modifier` or `OMOP Extension`); MAPPED rows only. |
| `TEST_OUTCOME` | `TEST_OUTCOME` | Outcome sent by the lab (H high, L low, N normal, A abnormal, ...) | AR/LABRA exception codes ([AR/LABRA - Poikkeustilanneviestit](https://91.202.112.142/codeserver/pages/publication-view-page.xhtml?distributionKey=10329&versionKey=324&returnLink=fromVersionPublicationList), following HL7 v2 table 0078); `<` and `>` are rewritten to `L` and `H`. N.B. clinicians report it is generated automatically and not always reliable, e.g. on panels it can apply to the whole panel while the free text differs per test. Conflicts with `OUTCOME_POS_EXTRACTED` are flagged in `QC_NOTES`; in general prefer the extracted columns. |
| `extracted::TEST_OUTCOME_TEXT` | `TEST_OUTCOME_TEXT_EXTRACTED` | Out-of-range result from the free text, standardised | `<comparator><value><unit>`, e.g. `YLI 3.0 ml` → `>3ml`: only texts with `<`, `>`, `yli` or `alle`, unit kept only if it is a known unit (as for `IS_UNIT_EXTRACTED`). Where that finds nothing, a text with `+` that has a value in `pos_text_mapping.tsv` (`+`, `++`, `3+`, mostly urine strips): the text itself. |
| `imputed::TEST_OUTCOME` | `TEST_OUTCOME_IMPUTED` | Outcome imputed from the harmonized value | `L` / `H` / `N` from per-OMOP limits in [`abnormality_estimation.table.tsv`](/src/kanta/engine/data/abnormality_estimation.table.tsv), learned from rows that have both a value and a lab outcome (WDL `learn`), in the harmonized units of the run they were learned from: rebuild them when the target units change. `*` (`L*`, `H*`): the limit was hard to estimate, use with caution. See the [handbook](https://docs.finngen.fi/finngen-data-specifics/red-library-data-individual-level-data/what-phenotype-files-are-available-in-sandbox-1/kanta-lab-values/data). |
| `extracted::IS_POS` | `OUTCOME_POS_EXTRACTED` | Positive (`1`) or negative (`0`) result from the free text | Free texts checked by hand, in [`pos_text_mapping.tsv`](/src/kanta/engine/data/pos_text_mapping.tsv): texts containing `pos`, `neg` or `+` (`NEGAT`, `++`), the same value on every test; no value for blood groups, genotypes and packages of results. |
| `QC_PASS` | `QC_PASS` | Numeric QC status | `2`: unchecked; `1`: the concept has QC rules and the row passed; `0`: failed a rule in [`omop_qc.tsv`](/src/kanta/engine/data/omop_qc.tsv) (impossible/implausible values, unresolvable units; each threshold is written in a unit and converted into the concept's harmonized unit through the harmonisation table when loaded, and a rule with no conversion is skipped with a warning) or has an outcome conflict. These are the filters used for GWAS and downstream analyses; check them against your own needs. |
| `QC_NOTES` | `QC_NOTES` | Why a row was flagged | `;`-separated: the failed rule's note (e.g. `IMPLAUSIBLE_VALUE`), `OUTCOME_EXTRACT_CONFLICT` (`TEST_OUTCOME` N with a positive extraction, or A with a negative one), `bimodal_split (...)` (unit injected where the units' value ranges overlap). |
| `CODING_SYSTEM` | `CODING_SYSTEM_OID` | Coding system (OID) of the test, kept as sent | Embeds the business ID (Y-tunnus) of the organization that owns it. |
| `CODING_SYSTEM_MAP` | `CODING_SYSTEM_ORG` | Name of that organization | The organization code in the OID (for CGI-hosted systems, the customer embedded in it) looked up in [`org_codes.tsv.gz`](/src/kanta/engine/data/org_codes.tsv.gz): every organization of THL's sote register, built from the register by [`kanta.refs`](/src/kanta/refs/orgs.py) when it is fetched (no data goes in). |
| `CODING_SYSTEM_MAAKUNTA` | NA | Maakunta of that organization | Same table. `NA` for private organizations and labs serving several regions. |
| `MEASUREMENT_STATUS` | `MEASUREMENT_STATUS` | Status of the result | Rows with status K, W, X, I, D or P are dropped (logged in `_errors.parquet`). See [AR/LABRA - Tutkimusvastauksien tulkintakoodit 1997](https://koodistopalvelu.kanta.fi/codeserver/pages/publication-view-page.xhtml?distributionKey=2637&versionKey=321&returnLink=fromVersionPublicationList). |
| `MEASUREMENT_METHOD` | `MEASUREMENT_METHOD` | How the test was done | `LAB` (laboratory), `POC` (point of care), `SELF` (self-measured). |
| `SERVICE_PROVIDER` | `SERVICE_PROVIDER_ID` | Pseudonymised ID of the service provider | Present on every row. |
| `REFERENCE_RANGE_GROUP` | `REFERENCE_RANGE_GROUP` | Reference range group, as text | Used, after `REFERENCE_RANGE_TEXT`, to fill the numeric limits (see [Reference ranges](#reference-ranges)). |
| `REFERENCE_RANGE_LOWER_VALUE` | `REFERENCE_RANGE_LOW_VALUE` | Lower reference limit | Sent by the lab, or filled from the reference text when the lab sent none. On the scale the lab reported (not harmonized). |
| `REFERENCE_RANGE_LOWER_UNIT` | `REFERENCE_RANGE_LOW_UNIT` | Unit of the lower limit | As sent; empty for limits filled from text. |
| `REFERENCE_RANGE_UPPER_VALUE` | `REFERENCE_RANGE_HIGH_VALUE` | Upper reference limit | As `REFERENCE_RANGE_LOW_VALUE`. A `0` sent with a lower limit above 0 is removed (see [Reference ranges](#reference-ranges)). |
| `REFERENCE_RANGE_UPPER_UNIT` | `REFERENCE_RANGE_HIGH_UNIT` | Unit of the upper limit | As `REFERENCE_RANGE_LOW_UNIT`. |
| `REFERENCE_RANGE_TEXT` | `REFERENCE_RANGE_TEXT` | Reference range as text (e.g. `117-155`, `<4`) | From the free-text file. |
| `REFERENCE_RANGE_SOURCE` | NA | Where the row's limits come from | `num`: sent by the lab; `text`: parsed from the reference text, used in the curated table (`use` = yes); `NA`: no limits. |
| `MEASUREMENT_FREE_TEXT` | NA | Free-text result | Sensitive: never released (see above). |
| `source::MEASUREMENT_VALUE` | NA | Value as sent, before cleaning | Snapshot right after reading. |
| `source::MEASUREMENT_UNIT` | NA | Unit as sent, before cleaning | |
| `source::TEST_NAME_ABBREVIATION` | NA | Test name as sent | |
| `source::TEST_OUTCOME` | NA | Outcome as sent | |
| `harmonization_omop::CONVERSION_FACTOR` | NA | Factor or formula used for the harmonized value | Debugging: the table's `CONVERSION`. |
| `cleaned-pre-inj::MEASUREMENT_UNIT` | NA | Unit before unit injection | Debugging: with the next column, isolates what primary injection changed. |
| `cleaned-post-inj::MEASUREMENT_UNIT` | NA | Unit after primary injection, before the harmonisation table's unit fix | The unit the harmonisation table is keyed on (with the test name), and the one the `summaries` report. |
| `_rowid_source` | NA | Row number in the source file | Links a row back to the raw data (the intake's `oid_map` bridge to the statement data). |

The engine also writes, next to the main file, `_errors.parquet` (the rows dropped, with the check and the
offending value, keyed by `ROWID`) and `_unit_lookup.tsv` (every unit spelling of >= 5 people and what the cleaning
makes of it).

The raw to output column mapping is as follows:

| Column in raw file | Column in engine output |
|---|---|
| FINNGENID | FINNGENID |
| EVENT\_AGE | EVENT\_AGE |
| APPROX\_EVENT\_DAY + TIME | APPROX\_EVENT\_DATETIME |
| laboratoriotutkimusnimike, paikallinentutkimusnimike\_koodi | TEST\_ID, TEST\_ID\_IS\_NATIONAL |
| paikallinentutkimusnimike\_selite | TEST\_NAME\_ABBREVIATION |
| tutkimuskoodistonjarjestelma | CODING\_SYSTEM |
| tutkimusvastauksentila | MEASUREMENT\_STATUS |
| tutkimustulosarvo | MEASUREMENT\_VALUE |
| tutkimustulosyksikko | MEASUREMENT\_UNIT |
| tutkimuksentekotapa | MEASUREMENT\_METHOD |
| tuloksenpoikkeavuus | TEST\_OUTCOME |
| viitearvoryhma | REFERENCE\_RANGE\_GROUP |
| viitevalialkuarvo | REFERENCE\_RANGE\_LOWER\_VALUE |
| viitevalialkuyksikko | REFERENCE\_RANGE\_LOWER\_UNIT |
| viitevaliloppuarvo | REFERENCE\_RANGE\_UPPER\_VALUE |
| viitevaliloppuyksikko | REFERENCE\_RANGE\_UPPER\_UNIT |
| viitevaliteksti (free-text file) | REFERENCE\_RANGE\_TEXT |
| tutkimustulosteksti (free-text file) | MEASUREMENT\_FREE\_TEXT |
| palvelutuottaja\_organisaatio | SERVICE\_PROVIDER |
| SEX (phenotype file) | SEX |

The pipeline (WDL tasks; see [WDL](#wdl)). Solid arrows run inside a workflow; dotted ones are the reviewed hand-offs
between runs (see [Running a release](#running-a-release)):

```mermaid
flowchart TD
  src["Source list<br/>main + free-text file pairs"] --> assemble
  pheno["Phenotype file<br/>SEX"] --> tidyup
  subgraph intake["intake.wdl"]
    assemble["assemble<br/>merge each pair, stack the pairs"] --> tidyup["tidyup<br/>deduplicate, add SEX and ROWID"]
    tidyup --> oid["OID map<br/>kanta.products.oid_map"]
  end
  refs["Pinned external tables<br/>kanta.refs, refs.lock.tsv"] -->|in the image| run_engine
  data["Learned and curated tables<br/>src/kanta/engine/data"] -->|in the image| run_engine
  tidyup -->|tidied parquet| run_engine
  subgraph engine["engine.wdl"]
    run_engine["run_engine<br/>engine output, release file,<br/>errors, unit lookup"]
    run_engine --> learn["learn<br/>kanta.learn: abnormality,<br/>posneg, ref_text_limits"]
    run_engine --> report["report<br/>kanta.report: summaries,<br/>release_diff, unit_review"]
    run_engine --> products["products<br/>kanta.products: metabolomics"]
    run_engine --> portal["portal (run_portal)<br/>kanta.qc_portal: value QC and site"]
    run_engine --> release["release<br/>engine files named with the release name"]
  end
  learn -.->|review, copy<br/>incl. reference limits| data
  run_engine -.->|engine output| inj["Unit injection<br/>kanta_lab_injection"]
  report -.->|summaries, incl. the<br/>reference limits filled| harm["OMOP mapping<br/>kanta_lab_harmonisation"]
  inj -.->|refs fetch injection| refs
  harm -.->|refs fetch harmonisation| refs
```

## Intake

### Merge of the raw data
The intake ([`kanta.intake.assemble`](/src/kanta/intake/assemble.py), WDL `intake.assemble`) reads the source list:
one pair of files (main data, free text) per line. Each pair is merged side by side row by row, after checking that
both files have the same number of rows and agree on their shared columns; the pairs are then stacked into
`<prefix>_assembled.parquet`.

### Duplicate removal and sorting
The intake's tidy-up step ([`kanta.intake.tidyup`](/src/kanta/intake/tidyup.py), WDL `intake.tidyup`):
- keeps only the columns the engine needs (renamed from `main.` / `freetext.`), plus `_rowid_source`;
- optionally keeps only the FINNGENIDs in `--include-ids-file` (e.g. the genotype-QC sample list), with the rows and
  people before and after in `<prefix>_include_filter.tsv`;
- sorts the rows by the key columns (FINNGENID, date, time, lab IDs, status, value, unit, outcome, service provider,
  free text; `COLUMNS_UNIQUENESS_SORT`) and keeps the first row per key, writing the dropped duplicates to
  `<prefix>_duplicates.parquet` (partitioned in buckets to spread the work);
- joins `SEX` from the phenotype file, numbers the rows (`_rowid`, the engine's `ROWID`) and replaces newlines and
  tabs inside text fields;
- in the WDL, also builds the `ROWID` → record OID lookup (`<prefix>_oid_map.parquet`,
  [`kanta.products.oid_map`](/src/kanta/products/README.md)), the bridge to the statement data. It only matches an engine output
  built from the same intake run.

## Engine
The [config file](/src/kanta/config.py) contains all the relevant "choices" about how to manipulate the data (which
columns to read and keep, how to rename them, which values to drop, the regexes, which reference tables to use, the
release columns), so there are virtually no hard-coded elements in the code itself.

The engine ([`kanta.engine`](/src/kanta/engine/)) reads the data in chunks of `--chunk-size` rows, processed in
parallel by `--n-workers` processes with pandas, with the reference tables loaded once per run
([`reference_data.py`](/src/kanta/engine/reference_data.py)). On each chunk, in this order
([`pipes.py`](/src/kanta/engine/pipes.py)): the input columns are renamed, the raw values snapshotted into the
`source::` columns, then the filters below run, and the output columns are selected. The
[filters folder](/src/kanta/engine/filters/) holds one script per step, each with a `run()` that chains its functions.

Locally, `python -m kanta.intake` and then `python -m kanta.engine` run the two stages (the tests run them the same
way). `--help` on each describes every option.

### [Minimal](/src/kanta/engine/filters/filter_minimal.py)
- `APPROX_EVENT_DATETIME` is built from the day and time; unparseable rows are dropped (and logged)
- spaces are removed from every text column except the free texts
- all types of NA/missing values (`Puuttuu`, `_`, `NULL`, `-1` outside the value column, etc.) are replaced with `NA`
- rows with a problematic measurement status (K, W, X, I, D, P) are dropped (and logged)
- `TEST_ID` and `TEST_ID_IS_NATIONAL` are derived from the national and local lab IDs
- `TEST_NAME_ABBREVIATION` is lower-cased, and mapped for national IDs [through the THL table](/src/kanta/engine/data/thl_lab_id_abbrv_map.txt)
  (an ID missing from it becomes the name itself)
- `CODING_SYSTEM_MAP` (organization name) and `CODING_SYSTEM_MAAKUNTA` (its maakunta) are looked up by the
  organization code in the OID in [`org_codes.tsv.gz`](/src/kanta/engine/data/org_codes.tsv.gz), built from THL's sote
  register by [`kanta.refs.orgs`](/src/kanta/refs/orgs.py)
- test names with problematic characters are edited (`ABBREVIATION_DELETION_PATTERNS` / `ABBREVIATION_REPLACEMENTS`
  in the config)
- `MEASUREMENT_METHOD` codes are mapped to `LAB` / `POC` / `SELF`

### [Reference ranges](/src/kanta/engine/filters/ref_range.py)
<a name="reference-ranges"></a>
Labs send numeric reference limits for only ~13% of rows, but most rows carry the range as text (`REFERENCE_RANGE_TEXT`, else `REFERENCE_RANGE_GROUP`, e.g. `117-155`, `<4`, `tavoite <3`). Right after the minimal step (test name and texts are final there):
- an upper limit of 0 with a lower limit above 0 is removed: some labs send a one-sided range (HDL `> 1.0`) that way;
- each row's text is cleaned into a key (`ref_key()` in [reference_data.py](/src/kanta/engine/reference_data.py)) and looked up with its test name in the curated table [`ref_text_limits.tsv`](/src/kanta/engine/data/ref_text_limits.tsv);
- rows without numeric limits from the lab get the table's limits when the pair has `use` = yes (one-sided texts fill one side); a row with any limit from the lab is never filled;
- `REFERENCE_RANGE_SOURCE` records `num` / `text`. Coverage goes from ~13% to ~77% of rows.

The table has one row per test name × text: the limits parsed from the text (plus sex/age written in it) by [`kanta.learn.ref_text_limits`](/src/kanta/learn/README.md), which also checks them against the rows of a run (values mostly inside, ages and sexes as written) in its tally, and the decision: `use` (yes = used, no = not used, empty = not decided yet, so not used), `lower_override`/`upper_override` (used instead of the parse), `NOTES`. Every pair is decided by a person with the `/update-ref` skill, from the learner's tally of a run (the parse and its checks are the proposal); therapeutic ranges (e.g. INR 2-3 on warfarin), labels and texts without a number are not used. The engine only reads the table.

### [Unit](/src/kanta/engine/filters/fix_unit.py)
- stray characters are removed from the unit, which is lower-cased
- units are fixed [through a mapping](/src/kanta/engine/data/unit_mapping.txt), then by regex (`UNIT_REPLACEMENTS` in the config); what each spelling becomes is in `_unit_lookup.tsv`
- `TEST_OUTCOME` is made consistent with the AR/LABRA standard: `<` → `L`, `>` → `H`

### [Harmonization](/src/kanta/engine/filters/harmonization.py)
- values from free text: where the value is missing and the free text is a number (after stripping prefixes like
  `tulos:`), it becomes the value (`IS_VALUE_EXTRACTED`), and a unit after it the unit (`IS_UNIT_EXTRACTED`), if it
  is a known unit. A text with anything else after the number (e.g. `4.7 hyytynyt`) is not extracted. Known units, after
  the same cleaning as the unit column:
  - every unit the harmonisation table lists (source or fixed, whatever the mapping status), and
  - every unit of the run's own unit column with at least 100 records (`FREE_TEXT_UNIT_MIN_RECORDS` in the config),
    except bare numbers (`0`, `5170`: a value or code typed into the unit field). Digits inside a unit are fine
    (`mmol/24h`); the only numeric unit is the table's UCUM `1`.

  The same list decides which units `TEST_OUTCOME_TEXT_EXTRACTED` keeps. It only governs free text: a row whose unit
  column says `0` keeps it (and is not harmonised, the table having no such pair).
- time points from free text: a value followed by a time point in brackets (`6.1 (2h)`, `5.4 (0)`, `5,9(2t)`,
  `7.2 (120') mmol/l`; `FREE_TEXT_TIME_POINT_RE` in the config), as in glucose tolerance series, is extracted as above
  and the time is appended to the test name in minutes: `p-gluk` → `p-gluk-0min`, `p-gluk-60min`, `p-gluk-120min`. A
  2 h value is a different measurement from a plain glucose, so it gets its own injection and harmonisation table row.
  Only a bare time fits in the brackets: `(2h p.p.)`, `(ei paasto)`, `(08:00)` or a second value (HbA1c `7.2 (55)`)
  are left alone.
- primary unit injection: a missing unit is guessed per test name from the value distributions
  ([`injection_results.tsv`](/src/kanta/engine/data/injection_results.tsv), made by kanta_lab_injection); overlapping
  value ranges are noted in `QC_NOTES`
- one lookup of the test name and the unit (after primary injection) in [`harmonisationTable.tsv`](/src/kanta/engine/data/harmonisationTable.tsv)
  (checked when loaded: unique test name x unit keys, known statuses, conversions that are a number or a formula in
  `X`; its checksum is logged), which gives:
  - secondary unit injection: the fixed unit, whatever the mapping status
  - the OMOP mapping: concept, quantity, status, LOINC group(s) and vocabulary (concept, groups and vocabulary on
    MAPPED rows only, OMOP ID `0` for the others)
  - unit harmonization to the concept's target unit (UCUM), by a factor or a formula in `X`, on MAPPED rows with a
    conversion
- `IS_UNIT_VALID`: whether the harmonisation table can convert the unit

### [Outcome](/src/kanta/engine/filters/outcome.py)
- `OUTCOME_POS_EXTRACTED`: free texts mapped by hand to 1/0 ([table](/src/kanta/engine/data/pos_text_mapping.tsv)): texts
  containing `pos`, `neg` or `+`, the same value on every test
- `TEST_OUTCOME_TEXT_EXTRACTED`: out-of-range results from the free text (`<`, `>`, `yli`, `alle`), standardised to
  `<comparator><value><unit>`
- texts with `+` that have a value in the pos/neg table (`+`, `++`, `3+`, mostly urine strips): the free text also
  becomes `TEST_OUTCOME_TEXT_EXTRACTED`, where the line above found nothing
- `TEST_OUTCOME_IMPUTED`: the harmonized value against the concept's limits
  ([table](/src/kanta/engine/data/abnormality_estimation.table.tsv)), learned from rows with both a value and a
  lab outcome

### [QC](/src/kanta/engine/filters/qc.py)
- values that look like a DDMMYY date typed into the value field are dropped (they can be birth dates or the exact
  examination date, which is otherwise shifted ± 2 weeks); logged
- [per-concept rules](/src/kanta/engine/data/omop_qc.tsv) on the harmonized value: impossible or implausible values,
  or units the pipeline can't resolve, get `QC_PASS` `0` and a note in `QC_NOTES`; rows of concepts with rules that
  pass get `1`, all others stay `2` (unchecked). A concept can have several limits per side, each with its own note: a
  value gets the note of the outermost one it fails
- rows whose `TEST_OUTCOME` contradicts the extracted positive/negative status get `QC_PASS` `0` and
  `OUTCOME_EXTRACT_CONFLICT`

## Running a release

A release takes several engine runs: each run produces the reference tables the next one needs, and they are plugged
back in before rerunning. The intake runs once per data delivery (again if the sample list changes); the engine runs
below all start from its tidied parquet.

1. **Dry run.** Its engine output is the input of the unit injection,
   [FINNGEN/kanta_lab_injection](https://github.com/FINNGEN/kanta_lab_injection): the run cleans up the units (and
   the test names and values) the injection learns from, and dumps the cleaned unit before any injection
   (`cleaned-pre-inj::MEASUREMENT_UNIT`). In principle the injection could start from the intake output and replicate
   the cleaning, but taking the dumped column from the engine guarantees exactly the same steps as the engine's.
   Before the injection, validate the unit cleaning (`unit_mapping.txt` and `UNIT_REPLACEMENTS`) on the run's
   `_unit_lookup.tsv` and `unit_review` output ([`kanta.report.unit_review`](/src/kanta/report/README.md)), and the free-text extraction
   (values, units and time points, e.g. which tests got a `-<n>min` name and which free texts still have no value):
   the injection learns from the cleaned units and the extracted values, under the final test names, so a rule change
   means a new dry run first. From the same run, plug back in the reference limits: review `ref_text_tally.tsv`
   (from the `learn` task) with `/update-ref` (new, changed and undecided pairs, one at a time), which writes
   [`ref_text_limits.tsv`](/src/kanta/engine/data/ref_text_limits.tsv); and the pos/neg texts: review
   `pos_text_tally.tsv` with `/update-posneg` into [`pos_text_mapping.tsv`](/src/kanta/engine/data/pos_text_mapping.tsv)
   (keyed on the free text alone, so neither the injection nor the OMOP mapping changes it). The coding systems need nothing: their
   organisations come from THL's register ([`org_codes.tsv.gz`](/src/kanta/engine/data/org_codes.tsv.gz)), which
   changes only with `python -m kanta.refs fetch sote`. **Step 1 ends by freezing THL's lab list with the unit mapping, and the
   coding tables** (`python -m kanta.refs freeze thl <date>`, which freezes `unit_mapping.txt` too, and `freeze coding
   <date>`): the injection learns under this run's test names from its cleaned units. Freezing the pos/neg table
   (`freeze posneg <date>`) is optional: do it when its values must stay the same from the summaries of step 2 to the
   release. The summaries warn when one of these isn't frozen, and `upstreamSettings.yaml` records the freeze dates. The unit regexes and the other
   text rules in `config.py` (`UNIT_REPLACEMENTS`, the test-name and free-text rules) are code, not frozen: leave them
   alone after step 1 too.
2. **Dry run with the new injection** (`refs fetch injection`) and the reference limits of step 1. Its `summaries`
   outputs go to the OMOP mapping (`summaryReference` carries the mean reference limits per test × unit, the ones
   filled from `ref_text_limits.tsv` included)
   ([FINNGEN/kanta_lab_harmonisation](https://github.com/FINNGEN/kanta_lab_harmonisation)).
   **Step 2 ends by freezing the injection** (`freeze injection <date>`).
3. **OMOP feedback loop.** With the updated mapping (`refs fetch harmonisation`), rerun and check the results with
   the phenotype team; repeat until the OMOP mapping is set. **Step 3 ends by fetching the final mapping and freezing
   it** (`refs fetch harmonisation`, then `freeze harmonisation <date>`): step 4 learns from it.
4. **Run on the final OMOP mapping** to build the OMOP-dependent table in the `learn` task: the
   abnormality limits (for
   [`abnormality_estimation.table.tsv`](/src/kanta/engine/data/abnormality_estimation.table.tsv)). Review them and plug
   them back in. Also refine the QC limits, rerunning as needed: [`omop_qc.tsv`](/src/kanta/engine/data/omop_qc.tsv)
   is for now a standalone table edited by hand, with no WDL task producing it.
5. **Final run**: the release, with every reference file frozen (`python -m kanta.refs verify`: none stale).

```mermaid
flowchart TD
  run1["1. Dry run"] -->|unit lookup,<br/>unit review| uval["Unit cleaning validation<br/>unit_mapping.txt + regexes"]
  uval -->|rules changed:<br/>rerun| run1
  uval -->|cleaned units;<br/>freeze thl + unit mapping,<br/>coding, optionally posneg| inj["Unit injection<br/>kanta_lab_injection"]
  run1 -->|reference limits,<br/>pos/neg texts,<br/>manual review| data["All tables<br/>src/kanta/engine/data<br/> up to date"]
  data -->|reference limits,<br/>pos/neg texts<br/>plugged in| run2
  inj -->|refs fetch injection| run2["2. Dry run"]
  run2 -->|summaries, incl.<br/>reference limits;<br/>freeze injection| omop["OMOP mapping<br/>kanta_lab_harmonisation"]
  omop -->|refs fetch harmonisation| run3["3. Rerun, review with<br/>the phenotype team"]
  run3 -->|update the mapping,<br/>rerun until set| run3
  run3 -->|mapping set:<br/>freeze harmonisation| run4["4. Run on the final<br/>OMOP mapping"]
  run4 -->|update QC limits| run4
  run4 -->|abnormality table,<br/> manual review| data
  data --> run5["5. Final run"]
```

Every table the engine reads is bundled in the image from [`src/kanta/engine/data/`](/src/kanta/engine/data/): the
external ones fetched and frozen with `kanta.refs`, the others learned or edited here; the table under
[Reference files and freezes](#reference-files) says how each is made.

Then commit and rebuild the engine image before the next run: `python docker/build_docker.py --push [--version v4]`
builds the image from the commit (`kanta:<short sha>[_<branch>][_<version>]`; uncommitted changes are left out), checks
the reference tables against the refs lock inside the build (a mismatch stops it), and prints the image to put in
`wdl/engine.json` and `wdl/intake.json`. It doesn't look upstream: `python -m kanta.refs check` does. Where
there is no git (a copy of the files without `.git`), it builds the pushed commit on GitHub whose files are exactly
the ones there, and stops if no branch has them; `build_docker.py BRANCH` builds a given branch or commit.

### Reference files and freezes
<a name="reference-files"></a>

The external files are pinned in [`src/kanta/refs/refs.lock.tsv`](/src/kanta/refs/refs.lock.tsv): source and branch
(for the GitHub files also the commit, and for the injection results the settings they were made with), sha256, fetch
date, freeze date and a note. The engine never downloads: a run stops when a file doesn't match the lock, and
`python -m kanta.refs` is the only way to change one ([how to update one](/src/kanta/refs/AGENTS.md)). Every fetch or freeze is a
data commit of its own: the file (if any) and the lock. Two tables edited here are in the lock too, so they can
be frozen: `unit_mapping.txt` and `pos_text_mapping.tsv` (source `internal`), pinned only while frozen. Only the files in the lock can be frozen:
the other tables in `engine/data/` (learned or edited here) change only through their own data commits.

| Command | What it does |
|---|---|
| `python -m kanta.refs verify [--brief]` | each file against the lock, the freezes, the steps that may be stale; exit 1 on a mismatch or freeze dates out of order (CI). `--brief` leaves out the file listing |
| `python -m kanta.refs check [NAME ...]` | downloads and shows what changed upstream, per file same / CHANGED / not compared; never writes. Skips files frozen today (`--include-frozen`, or naming one, compares it). Ends with a table (frozen, upstream) and the ACT / INFO lines. Only upstream: `verify` checks the files against the lock |
| `python -m kanta.refs fetch NAME [--branch B]` | writes the new file and its lock row (`sote` and `municipality_history` also rebuild `org_codes.tsv.gz`). `--branch` applies only to the GitHub files, `injection` and `harmonisation`: the branch is the one in the lock's source URL, and `--branch` (or `--url`) moves it. `harmonisation` is in a private repository: check and fetch it with a GitHub login that can read it (`gh auth login`, or `GITHUB_TOKEN`). `thl` and `sote` come from koodistopalvelu.kanta.fi, reachable only from Finland and allowed countries: check and fetch them from a machine that can reach it |
| `python -m kanta.refs freeze NAME DATE [--next-release]` | sets the freeze date of NAME's step of the chain, of `coding` or of `posneg` |

**Freezes.** A freeze date is the first day `fetch` refuses to change a file (a freeze dated today holds at once), so a
release can't pick up an upstream change by accident. The files freeze in three units:
- **The chain** (`thl`, `unit_mapping`) → `injection` → `harmonisation`, frozen in that order: the injection learns
  under THL's test names from the units `unit_mapping.txt` cleans, its results are keyed by test name, and the
  harmonisation table is built on the injected units. The files of a step freeze together (`freeze thl` also freezes
  `unit_mapping`). Freezing a step also freezes the steps before it (`freeze harmonisation D` sets the others to D,
  unless they are frozen earlier). A step can't move past a step after it; `--next-release` moves the step and every
  step after it.
- **The coding tables** (`sote`, `municipality_history`, `org_codes`) only name organisations and maakunnat
  (`CODING_SYSTEM_MAP`, `CODING_SYSTEM_MAAKUNTA`), so they aren't tied to the chain: `freeze coding D` freezes all
  three together (it also keeps the QC portal stable).
- **The pos/neg table** (`posneg`) depends on none of the others: `freeze posneg D` freezes it alone. It refuses while
  a text gone from the data still waits for an answer (`/update-posneg`).

The release steps above say when each is frozen.

**After a freeze** `fetch` refuses, and `verify` (CI) fails on an edit of a frozen `unit_mapping.txt` or `pos_text_mapping.tsv`. A fix this
release can't do without: `fetch NAME --hotfix "REASON"`, which keeps the freeze date and records the reason in the
lock's `note` (for `unit_mapping` and `posneg`, it records the edited file). A postponed release: a later date lifts a freeze
(`freeze STEP LATER_DATE`, the later steps first); nothing clears one. The next release: `freeze STEP DATE
--next-release`, then fetch. `verify` warns when a step was fetched before the step before it (e.g. `thl` hotfixed
after `injection` was made): the later step may need redoing.

**The engine's tables.** Every table the engine reads, in [`src/kanta/engine/data/`](/src/kanta/engine/data/) (the
inputs of the organisation codes in [`src/kanta/refs/data/`](/src/kanta/refs/data/)):

| Table | Source | Made by | Description |
|---|---|---|---|
| `thl_lab_id_abbrv_map.txt` | external: THL (chain, step 1) | `kanta.refs fetch thl` | THL's national lab code list: national test code → test name (abbreviation); names the national tests |
| `injection_results.tsv` | external: [kanta_lab_injection](https://github.com/FINNGEN/kanta_lab_injection) (chain, step 2) | made upstream from a dry run's output; `kanta.refs fetch injection` | primary unit injection: per test name, the unit to give a value with none, from the value distributions of the units seen for that test |
| `harmonisationTable.tsv` | external: [kanta_lab_harmonisation](https://github.com/FINNGEN/kanta_lab_harmonisation) (chain, step 3) | made upstream from the summaries; `kanta.refs fetch harmonisation` | test name × unit → OMOP concept, harmonised unit and conversion; its `UNIT` where it differs from `MEASUREMENT_UNIT` is the secondary injection (e.g. b-hkr `osuus` → `ratio`) |
| `org_codes.tsv.gz`, built from `refs/data/`: `sote.txt.gz`, `municipality_history.tsv` | external: THL's sote organisation register and Statistics Finland's municipality classifications (coding) | `kanta.refs fetch sote` / `municipality_history`. Either fetch rebuilds `org_codes` (`kanta.refs.orgs`; `fetch org_codes` after a change to its rules) | organisation code → name and maakunta (`CODING_SYSTEM_MAP`, `CODING_SYSTEM_MAAKUNTA`); the engine reads only `org_codes`, the other two are its inputs |
| `unit_mapping.txt` | internal (chain, step 1) | by hand, reviewed on a dry run with `kanta.report.unit_review`; frozen with `freeze thl` / `unit_mapping` | raw unit spelling → clean unit; global rules only (a fix that depends on the test is secondary injection) |
| `ref_text_limits.tsv` | internal | `kanta.learn.ref_text_limits` (WDL `learn`) → `/update-ref` | reference-range text → numeric low and high limits, where the lab sent text only |
| `pos_text_mapping.tsv` | internal (freeze optional, alone, step 1) | `kanta.learn.posneg` (WDL `learn`) → `/update-posneg`; `freeze posneg` | free text → positive or negative (`extracted::IS_POS`), the same on every test; with the counts of the last run; only texts of ≥ 100 records |
| `abnormality_estimation.table.tsv` | internal | `kanta.learn.abnormality` (WDL `learn`) → [rules](/src/kanta/learn/AGENTS.md) | low and high limits per OMOP concept, for `TEST_OUTCOME_IMPUTED`; learned on the final OMOP mapping |
| `omop_qc.tsv` | internal | by hand, then `python -m kanta.engine.data_format` to sort it (a test checks the order) | QC thresholds per OMOP concept (impossible or implausible values, wrong units), for `QC_PASS` |

## WDL

[`wdl/intake.wdl`](/wdl/intake.wdl) runs `assemble` and `tidyup` (above). [`wdl/engine.wdl`](/wdl/engine.wdl) runs
the engine on the tidied parquet, then builds the QC and reference tables for the next release from its output:

| Task | What it produces |
|---|---|
| `run_engine` | The engine output, the release file, `_errors.parquet`, `_unit_lookup.tsv` and the log (its `META` lines at the top: a hash of the code, each `engine/data` table's sha256, the refs lock; [`kanta.log_utils`](/src/kanta/log_utils.py)) |
| `learn` | The tables and tallies for the next run: the per-concept abnormality limits, for `abnormality_estimation.table.tsv` ([`kanta.learn.abnormality`](/src/kanta/learn/README.md)), `pos_text_tally.tsv` (free texts `pos_text_mapping.tsv` can map, `/update-posneg`; [`kanta.learn.posneg`](/src/kanta/learn/README.md)) and `ref_text_tally.tsv` (reference limits from text, `/update-ref`; [`kanta.learn.ref_text_limits`](/src/kanta/learn/README.md)) |
| `report` | The reports on the engine output ([`kanta.report`](/src/kanta/report/README.md)), in two lanes side by side. Reruns each new day (it takes the release name): the summary tables per test name × unit, for the OMOP mappings, with the settings behind them in `upstreamSettings.yaml` (`summaries`; the published ones are in [`published/summaries/`](/published/summaries/)); `<release>_release_diff.html`, what changed since the earlier run (`old_engine_parquet`; its `_errors.parquet` next to it unless `old_errors_parquet` is given) and why, per OMOP concept, test × unit mapping and reference limits, figures embedded (`release_diff`); `<release>_unit_mapping_review.tsv`, `unit_mapping.txt` rule by rule with the records, people, test names and OMOP IDs each rule changed in the run, plus the spellings only the regexes changed (≥ 5 people) (`unit_review`) |
| `products` | The data products unpacked from the engine output ([`kanta.products`](/src/kanta/products/README.md)), named with the release name: the Nightingale metabolomics panel and risk scores, from free text (`metabolomics`) |
| `portal` | Only with `run_portal` (default on): the QC portal on the engine output ([`kanta.qc_portal`](/src/kanta/qc_portal/README.md)), one job per concept, as many at once as fit in `portal_memory_gb` (default 48; `portal_cpus` 64). Out come the site, `<run>_qc_portal.tar.gz` (unpack it where it is served), and its logs, `<run>_qc_portal_logs.tar.gz` (per-concept timings and peak memory); the caches and intermediate tables stay in the task |
| `release` | The engine outputs named with the release name (`<prefix>_<YYYY_MM_DD>`); it starts as soon as `run_engine` ends |

The tables and tallies these tasks produce go into `src/kanta/engine/data/` only through the skills named above
(rules in [`src/kanta/learn/AGENTS.md`](/src/kanta/learn/AGENTS.md)); the engine never writes them.

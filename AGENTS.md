# AGENTS.md

Instructions for agents working in this repository. Kanta lab results (individual-level FinnGen health data). The
pipeline map says where each part is and how each table changes; the README section it links explains the part. Rules
in a folder's own `AGENTS.md` or `CLAUDE.md` (e.g. `src/kanta/qc_portal/`) override these.

## Pipeline map
A skill `/<name>` is the procedure in `.claude/skills/<name>/SKILL.md`, which any agent can follow.
- **Intake** (`kanta.intake`, `wdl/intake.wdl`), once per data delivery: the raw files in, one tidied parquet out.
  [Intake](README.md#intake)
- **Engine** (`kanta.engine`, task `run_engine` of `wdl/engine.wdl`): the tidied parquet in, one run folder out
  (Working with the data, below). Filters in `src/kanta/engine/filters/`, run in the order of `pipes.run_all`.
  [Engine](README.md#engine), [Output](README.md#output)
- **After the engine**, same WDL: `learn` (the tables and tallies the next run needs), `report` (summaries for the
  OMOP mapping, release diff, unit review), `products`, `release`. `kanta.qc_portal` runs on its own; `scripts/` holds
  dev tooling and research only. [WDL](README.md#wdl), [Repository layout](README.md#repository-layout)
- **A release is several engine runs**, each making tables the next one reads. `python -m kanta.refs verify` shows
  the freezes so far. [Running a release](README.md#running-a-release)
- **The engine's tables** (`src/kanta/engine/data/`) change only this way ([every table](README.md#reference-files)):
  - external files (THL, injection, harmonisation, organisation codes): `src/kanta/refs/AGENTS.md`
  - `ref_text_limits.tsv`: `/update-ref`; `pos_text_mapping.tsv`: `/update-posneg` (frozen: `src/kanta/refs/AGENTS.md`)
  - `abnormality_estimation.table.tsv` (a table a learner proposes whole): `src/kanta/learn/AGENTS.md`
  - `unit_mapping.txt` and `omop_qc.tsv`: by hand, as data commits (Testing, below); `unit_mapping.txt` in a freeze:
    `src/kanta/refs/AGENTS.md`
- **Engine code** (filters, pipes, what the engine reads): `/engine-change`.

## Privacy: the default
These apply by default. When the user says the work is for refinery, they can override them: follow what they say
for that work, and go back to these rules afterwards.
- Nothing published (repo, website, issue, figure, report, slides) may cover fewer than 5 distinct **people**, not
  rows. This covers every count: table cells, bins, chart points, shares, counts inside text, and data in page source
  or JSON.
- No back-calculation: if a total and its parts are shown, the remainder is 0 or ≥ 5 people (secondary suppression);
  a share needs the part and the rest each nobody or ≥ 5 people.
- Below the threshold write `BELOW_THRESHOLD` or leave the item out. Never "fewer than 5".
- Before committing anything derived from data, scan every output (TSV, JSON, embedded page data) for counts under 5:
  `python -m kanta.privacy scan <files or folders>` (default: `published/` and every `data/` folder of the package;
  `tests/test_privacy_scan.py` runs it in CI). It sees counts only: people behind enough rows and back-calculation
  still need the people gates upstream.
- Figures, slides and reports: aggregates only, never FINNGENIDs, row-level values or full Service Provider hashes
  (first 5 characters at most). One exception: the QC portal's Service Provider table (`service_providers.tsv`)
  lists each SP's full ID, for SPs of at least 5 people, so the data can be joined on it.

## Working with the data
- The real data lives only in the secure data environment. Develop and test elsewhere on synthetic data, and don't
  guess at real distributions: say what to run there and what to report back.
- Make scripts easy to check remotely: `--help`, a default input, clear log lines and counts, and a `--test` /
  small-input path.
- Each engine run writes a folder `<prefix>_<YYYY_MM_DD>/` with the main output `<same>.parquet` and, next to it,
  the `_RELEASE` and `_errors` parquets, `_unit_lookup.tsv` and summary TSVs. Scripts default to the latest run.
- Quick queries: `clickhouse local -q "…"` (`file()` takes globs; end with `FORMAT PrettyCompact`). Scripts in the
  repo use duckdb.

## Testing
- Test on synthetic data only, generated outside the repo. Plant privacy traps (groups of 2–4 people) and check they
  never come out.
- Engine changes: one at a time, planned, validated on synthetic data at three levels (`src/kanta/engine/AGENTS.md`).
- Golden files (`tests/**/output_GOLDEN.json`) are written only by `pytest <test> --update-goldens`, never by hand.
  When a golden test fails, report its column diff, label each difference expected or unexpected, and stop until the
  user approves the update.
- Goldens and committed data tables (`src/kanta/**/data/`, `src/kanta/refs/refs.lock.tsv`, `published/`) change in
  commits of their own: `goldens: <reason>` (the diff in the body), `data: <table> from <run or source>`. CI checks
  it (`scripts/dev/check_commits.py`); adding a new file with the code that uses it is fine.
- The engine never downloads: external reference files change only through `python -m kanta.refs fetch`, which updates
  `src/kanta/refs/refs.lock.tsv`. An update is a data commit of its own (file + lock).

## Files
- In the repo, write only code and the files the user asks for: no outputs, caches (`__pycache__`,
  `.pytest_cache`), data dumps or figures.

## Memory (the data environment has 31 GB and freezes on out-of-memory: there is no swap)
- In duckdb: no per-group `count(distinct …)` or quantiles over the full data. Use plain group-bys (they spill),
  two-stage distinct (group by key + person first), people sketches, and cached slim parquets.
- One duckdb query over the full data keeps a memory limit of about 50% of RAM (`kanta.runs.memory_limit()`), so
  it spills before the machine runs out; its threads can be all the CPUs. The same applies to `clickhouse local`.
- Parallel work is bounded by memory, not CPUs. A script that runs work in parallel (processes or threads) knows
  the peak memory of one unit (a chunk, a batch, a job), from its size limit (the engine's `--chunk-size`,
  abnormality's `--batch-size`) or from a measurement (a `--test` that records the peak, as the QC portal's), and
  runs as many at once as fit in the RAM minus a margin.

## Sibling repos
These assume the FinnGen repos are checked out side by side:
[kanta_lab_injection](https://github.com/FINNGEN/kanta_lab_injection) and
[kanta_lab_harmonisation_public](https://github.com/FINNGEN/kanta_lab_harmonisation_public).
- After any change to the unharmonized suggestions (`kanta_lab_injection/scripts/unharmonized/suggest.py`), check
  whether the same logic lives in `kanta_lab_harmonisation_public/.claude/skills/fix-errors/scripts/suggestUnitFix.py`
  and port the change there, or say why it does not apply.
- `published/summaries/` (written by `kanta.report.summaries`) feeds `kanta_lab_harmonisation_public` (copied into `DATA/1_Input/0_KantaAgregatedData/`). After
  any change to a summary table's columns, values or masking, grep that repo for the table and column names (step
  `SCRIPTS/1_Input/1_BuildKantaAgregatedTable`, `kanta_summary.md`, the `fix-errors` skill scripts) and say what needs
  to change there, or why nothing does.

## Conventions
- Simplify and fold: new code goes into an existing module or script that fits, not into a new file; a new script,
  module or option needs a reason a fold can't meet. When in doubt, the smaller change with fewer files wins.
- New reports or web pages: demo on fictitious data first, show it, then wire in the real data.
- Units are fixed in two stages: primary injection (the engine, from the values) and secondary injection (test-name
  fixes in the harmonisation table of kanta_lab_harmonisation_public). Engine unit rules hold only global truths
  (typos, unambiguous spellings); a fix that depends on the test is secondary injection.
- Code structure: dependencies point one way (`tests/test_layers.py`). `scripts/` may import `kanta`, never the
  reverse; `learn`, `report`, `products`, `qc_portal` and `refs` never import each other. Code two of them need goes
  down into the core (`config`, `runs`, `privacy`, `sp`); results pass between steps as files. Paths live in
  `kanta.config` (no `parents[N]`, no `sys.path` edits, no hard-coded `/mnt/...`).
- Commit or push only when asked. The dev branch changes over time: before branching, committing or opening a PR,
  check which one is current (`git branch -a`, recent activity, or ask). PRs go to `master`.

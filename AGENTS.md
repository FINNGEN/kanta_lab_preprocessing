# AGENTS.md

Instructions for agents working in this repository. Kanta lab results (individual-level FinnGen health data):
`src/kanta` is everything that runs or is reused (the pipeline `kanta.intake` then `kanta.engine`, run by `wdl/`, and
`refs`, `learn`, `report`, `products`, `qc_portal`); `scripts/` holds only dev tooling and research. Read `README.md`
(Repository layout) for what each part does; this file only says how to work with it. Rules in a folder's own
`AGENTS.md` or `CLAUDE.md` (e.g. `src/kanta/qc_portal/`) override these.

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

## Memory (the data environment has 16 GB and freezes on out-of-memory)
- In duckdb: no per-group `count(distinct …)` or quantiles over the full data. Use plain group-bys (they spill),
  two-stage distinct (group by key + person first), people sketches, and cached slim parquets.
- Keep a memory limit (about 50% of RAM) and at most one thread per 2 GB of RAM (`kanta.runs.default_threads()`).
  Run the largest jobs one at a time. The same applies to `clickhouse local`.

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

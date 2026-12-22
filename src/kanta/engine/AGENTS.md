# AGENTS.md (src/kanta/engine)

Rules for changing the engine; the root `AGENTS.md` applies too. The full step-by-step procedure, which any agent can
follow, is `.claude/skills/engine-change/SKILL.md` (`/engine-change` in Claude Code).

- One change at a time, planned first: where (the filter in `filters/`, its step in `pipes.run_all`), the tables in
  `data/` it reads, and the expected effect (which fields and tests change, row counts, `_errors`). A unit fix that
  depends on the test is secondary injection (root `AGENTS.md`, Conventions), not an engine rule.
- Validate at three levels:
  1. `pytest tests`: the wide-net golden for the basic behaviour, plus a test for the new behaviour that fails before
     the change and passes after (a unit test in the existing test file of that filter or table).
  2. The small synthetic set (~400k rows, `scripts/dev/synthetic/make_synthetic.py` from the published summaries) for
     every change.
  3. The full set (`--sizing scaled`, ~3.4M rows, scaled from the real counts) for big changes.

  Run the engine on `synthetic.parquet` before and after the change and compare them with
  `scripts/dev/synthetic/compare_runs.py --expect <fields> [--expect-tests <tests>]`: exit 0 means only the planned
  fields (and tests) changed; `--expect none` for a refactor.
- Tables in `data/`: learned ones come from `kanta.learn` (a proposal a person reviews and commits), external ones
  only from `python -m kanta.refs fetch`; a hand edit of a curated table is a data commit of its own.

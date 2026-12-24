# AGENTS.md (src/kanta/learn)

Rules for the learners (`abnormality.py`, `posneg.py`, `ref_text_limits.py`) and the tables they feed; the root
`AGENTS.md` applies too. The learners read a real engine run, so they run only in the data environment, and they never
write into `engine/data/` themselves: they propose a table or a tally, and a person commits it.

- A change to a learner, however small, runs on synthetic data before it touches real data: an engine run of the small
  synthetic set, plus a small parquet made up for the change with planted privacy traps (groups of 2-4 people, one
  person with many rows, rows without a FINNGENID, a few people alone at the edge of a distribution). Inputs and
  outputs go to the scratch folder, never the repo.
- Every trap must be gone from the output: `python -m kanta.privacy scan <every output meant for the repo>` finds
  nothing, and each trap is looked up by key (the scan sees counts, not the people behind a value). Then
  `pytest tests/test_learn_*.py tests/test_privacy_scan.py`, and report the trap results.
- Every row of a learned table carries a people count (`tests/test_privacy_scan.py` checks it): a learner that writes
  a new table adds one. One exception: `NA` in `pos_text_mapping.tsv`, on a text gone from the last tally that
  `/update-posneg` keeps until its changed form is decided.
- A proposed table is committed only after: the privacy scan of the table finds nothing (a finding is fixed in the
  learner, never by masking cells by hand), `pytest tests` passes, the engine on synthetic data changes only what the
  table drives, and the commit holds the table alone (`data: <table> from <run>`).
- A table a learner proposes whole (today `abnormality`) comes from the WDL `learn` task, which also scans it
  (`abnormality_table`): copy it over the committed table, then the commit rules above. A table decided row by row
  from a learner's tally goes through its review skill (`/update-posneg` for `pos_text_mapping.tsv`, `/update-ref` for
  `ref_text_limits.tsv`). A new learned table follows one of the two, and gets its section in `README.md`.

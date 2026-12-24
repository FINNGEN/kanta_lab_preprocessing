# AGENTS.md (src/kanta/refs)

How to update an external reference file (`injection`, `harmonisation`, `thl`, `sote`, `municipality_history`, and
`org_codes`, built from the last two). The root `AGENTS.md` applies too. The commands and the freezes are explained in
[Reference files and freezes](../../../README.md#reference-files) and `python -m kanta.refs --help`.

- **Look first**: `python -m kanta.refs verify`, then `check <name>` (never writes). Report what changed (rows, and for
  `harmonisation` and `injection` which tests) and what each ACT / INFO line means for this update. When a source can't
  be reached from here (the THL files), give the user the command to run where it can.
- **Ask before `fetch`**: it rewrites a tracked file and the lock. Then `verify` again, and report the steps it warns
  may be stale. Never edit `src/kanta/refs/data/` or the lock by hand.
- **A freeze is the user's decision**: when `fetch` refuses, or `verify` fails on an edited `unit_mapping.txt` or
  `pos_text_mapping.tsv`, stop and ask: a fix for this release (`--hotfix REASON`, in their words) or the next release
  (`freeze ... --next-release`; `coding` and `posneg`: just a later date).
- **Organisation codes**: `fetch` of `sote` or `municipality_history` prints what changes in `org_codes.tsv.gz`. Review
  it with the user: changed names and maakunnat of codes that are in the data, and codes the register no longer
  resolves. After a change to the rules in `orgs.py`, `fetch org_codes`.
- **Checks**: `pytest`, then the engine on the small synthetic set before and after (`/engine-change`, steps 2 and 5).
  What each file may change (`release_diff --expect`):
  - `injection`: `unit_post_inj` and what follows from it
  - `harmonisation`: `omop`, `harmonised_unit`, `harmonised_value`, `factor`, the other `harmonization_omop::` columns,
    and through them `unit`, `qc`, `QC_NOTES`, `imputed_outcome`
  - `sote`, `municipality_history`: only `CODING_SYSTEM_MAP` and `CODING_SYSTEM_MAAKUNTA`
- **Commit**, when the user asks: `data: refs <name> from <source>@<commit or date>`, with only the file and
  `refs.lock.tsv` (and `org_codes.tsv.gz` when it was rebuilt).

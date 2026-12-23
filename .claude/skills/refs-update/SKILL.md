---
name: refs-update
description: Update an external reference file (injection, harmonisation, thl, sote, municipality_history) through python -m kanta.refs: check what changed upstream, fetch after approval (file + lock; sote and municipality_history also rebuild the organisation codes, org_codes.tsv.gz; org_codes alone after a change to its rules), handle freezes and hotfixes (unit_mapping edits in a freeze too), review what the engine would name differently, check the engine on synthetic data, and commit the files and lock on their own.
argument-hint: <name, e.g. injection [--branch dev]>
---

# Reference update: $ARGUMENTS

External reference files change only through `python -m kanta.refs` (AGENTS.md, Testing). The engine never downloads.

## 1. What would change (never writes)
```bash
python -m kanta.refs verify
python -m kanta.refs check <name>
```
`check` ends with a table (frozen, file against the lock, upstream) and STOP / ACT / INFO lines: act on STOP and ACT
first, and say what each INFO means for this update. Report the change (rows added, removed, changed; for the
harmonisation and injection tables, which tests). `--branch` applies only to the GitHub files (`injection`,
`harmonisation`). `harmonisation` is in a private repository: it needs a GitHub login that can read it (`gh auth
login`, or `GITHUB_TOKEN`). The THL sources (`thl`, `sote`) are on koodistopalvelu.kanta.fi, reachable only from Finland and
allowed countries: if the download fails, say so and give the command for the user to run on a machine that can
reach it.

## 2. Fetch, after approval
Ask the user before fetching: it rewrites a tracked file and the lock. Then
```bash
python -m kanta.refs fetch <name> [--branch B]
python -m kanta.refs verify
```
If fetch refuses because the file is frozen (from its freeze date on), stop: an update in a freeze is a release decision
made by the user, never by default: a fix for this release (`fetch <name> --hotfix REASON`, in their words), or the
next release (`python -m kanta.refs freeze <step> DATE --next-release`, then fetch). Freezes go in order
(`thl`, `unit_mapping`) -> `injection` -> `harmonisation`; the coding tables (`sote`, `municipality_history`,
`org_codes`) freeze together as `coding`. `unit_mapping.txt` is edited here, not fetched: when `verify` fails on it, it
was edited in a freeze, and recording the edit (`fetch unit_mapping --hotfix REASON`) is the user's decision too.
Only the files in the lock freeze: the learned and curated tables in `engine/data/` don't (they change through their
own data commits). After a fetch of `thl` or `injection`, report the steps `verify` warns may be stale: they may need
redoing (a new THL list renames tests, which the injection results are keyed by).

**The organisation codes.** `org_codes.tsv.gz` (`src/kanta/engine/data/`, the engine's coding system -> organisation
and maakunta) is built from `sote` and `municipality_history` by `kanta.refs.orgs`, never downloaded and never edited:
fetching one of its inputs rebuilds it and its lock row, and fetch prints its diff (codes added, removed, changed, with
the old and new name and maakunta). That diff is what the engine will name differently: review it with the user,
especially changed names and maakunnat of codes that are in the data (merged or renamed organisations, municipalities
moved), and new codes the register no longer resolves (`git diff` shows the rows once `git config diff.gz.textconv
zcat` is set). After a change to the rules in `kanta/refs/orgs.py` (`MANUAL_ORGS`, `MULTI_REGION_LABS`), rebuild it
alone with `python -m kanta.refs fetch org_codes`. `verify` fails when it differs from a rebuild of its inputs.

## 3. Checks
- `pytest -p no:cacheprovider tests`: `test_refs_match_their_lock` must pass, `test_privacy_scan` scans the file (the
  injection table carries counts); golden failures: report the column diff
  and stop.
- The engine on the small synthetic set before and after, with `kanta.report.release_diff --expect <fields>` (see
  `/engine-change` step 5): e.g. injection drives `unit_post_inj` and what follows from it; harmonisation drives
  `omop`, `harmonised_unit`, `harmonised_value`, `factor` and the other `harmonization_omop::` columns, and through
  them `unit`, `qc`, `QC_NOTES` and `imputed_outcome`; sote and municipality_history drive only `CODING_SYSTEM_MAP`
  and `CODING_SYSTEM_MAAKUNTA`.

## 4. Sibling repositories
The harmonisation table comes from kanta_lab_harmonisation and the injection results from kanta_lab_injection:
name the upstream commit or branch in the commit message. If the change needs work upstream, say what, there.

## 5. Commit on its own
Propose `data: refs <name> from <source>@<commit or date>` with exactly the file and `src/kanta/refs/refs.lock.tsv`
(plus `src/kanta/engine/data/org_codes.tsv.gz` when it was rebuilt).
Commit only when the user asks.

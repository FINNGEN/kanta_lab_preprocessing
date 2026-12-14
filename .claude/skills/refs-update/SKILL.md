---
name: refs-update
description: Update an external reference file (injection, harmonisation, thl, sote, municipality_history) through python -m kanta.refs: check what changed upstream, fetch after approval (file + lock), check the engine on synthetic data, and commit file and lock on their own.
argument-hint: <name, e.g. injection [--branch dev]>
---

# Reference update: $ARGUMENTS

External reference files change only through `python -m kanta.refs` (AGENTS.md, Testing). The engine never downloads.

## 1. What would change (never writes)
```bash
python -m kanta.refs status
python -m kanta.refs check <name>
```
Report the change (rows added, removed, changed; for the harmonisation and injection tables, which tests). The THL
sources (`thl`, `sote`) are reachable only from Finland and allowed countries: if the download fails, say so and give
the command for the user to run on a machine that can reach them.

## 2. Fetch, after approval
Ask the user before fetching: it rewrites a tracked file and the lock. Then
```bash
python -m kanta.refs fetch <name> [--branch B]
python -m kanta.refs verify
```
If fetch refuses because the file's freeze date has passed, stop: an update after the freeze is a release decision
(`--next-release DATE`), made by the user, never by default.

## 3. Checks
- `python -m kanta.privacy scan <the file>` (the injection table carries counts).
- `pytest -p no:cacheprovider tests`: `test_refs_match_their_lock` must pass; golden failures: report the column diff
  and stop.
- The engine on the small synthetic set before and after, with `compare_runs.py --expect <fields>` (see
  `/engine-change` step 5): e.g. injection drives `unit_post_inj` and what follows from it; harmonisation drives
  `omop`, `harmonised_unit`, `harmonised_value`, `factor`.

## 4. Sibling repositories
The harmonisation table comes from kanta_lab_harmonisation_public and the injection results from kanta_lab_injection:
name the upstream commit or branch in the commit message. If the change needs work upstream, say what, there.

## 5. Commit on its own
Propose `data: refs <name> from <source>@<commit or date>` with exactly the file and `src/kanta/refs/refs.lock.tsv`.
Commit only when the user asks.

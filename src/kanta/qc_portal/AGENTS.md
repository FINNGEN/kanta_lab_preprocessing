# kanta.qc_portal: rules for editing

These scripts build reports and a static web portal from individual-level health data (Kanta lab results). The
repository's `AGENTS.md` applies here too (privacy, memory, testing); this file adds what the reports and the portal
need. Every change, including small page tweaks, must keep these rules. Read `README.md` here for what each script
does.

## Privacy: how it is enforced here (never relax it)
`MIN_N = 5` people is fixed in the portal. `kanta.privacy` owns the gating helpers (imported as `P` in the audit and
the portal; by name in sp_qc): use them, don't write new ones. Shared machinery (row cache, run folders, names) is
`common.py` (`C`), the audit vocabulary the portal shows `verdicts.py` (`V`). The three steps (`sp_qc.py`, `audit.py`,
`portal.py`) import from these and never from each other.
- **People counts come from sketches.** Each aggregate row carries the 5 smallest distinct person hashes; merge
  them with `P.merge_sketch` for the ≥ 5 test.
- **Secondary suppression and shares:** `P.suppress_group`, `P.share_ok`. Pool small bins or years with their
  neighbours (`P.pool_adjacent`, `P.safe_bins`). The marker is `P.BELOW`.
- **Service Provider (lab) tables publish shares and people, not row counts.** Row counts summed across concepts
  could be differenced against other tables. The one exception is a lab's rows in a concept, which is the sum of
  the lab-years sp_qc already publishes in `_sp_year.tsv`. Region tables use percentages and official population
  only, no people counts.
- Every TSV goes through `P.publish_tsv(df, path, count_cols=...)`, which refuses counts of 1–4. Every count shown
  in HTML goes through `count_td` (it sets `data-n`). `scan_site` checks every TSV and every `data-n` before the
  site is swapped in; keep new outputs inside what it scans.
- Private files (`labs/ids.parquet`, the caches, pseudonyms, person hashes) are never copied to the site.
- Explanatory figures (e.g. the naming diagram) use made-up names, codes and shares, never real records.

## Architecture
- **Tables first, figures follow.** Gate the numbers in the tables stage, and draw every chart in the site stage
  from those gated tables only, never from raw rows.
- **The portal is static and offline:** plain HTML, CSS and vanilla JS with inline SVG. No CDN, no external
  libraries, no server code, no PNGs on the pages (draw natively). The scripts write TSVs only. The site carries no data
  files, except the Service Provider tables (`service_providers.tsv`
  at the top, `lab/*.tsv`); `scan_site` checks them and the HTML. The map
  comes from `data/maakunta_map.json` (next to this file) via `assets/finland.js`.
- The Service Provider naming rule lives in `kanta.sp` (`Labels`). Change it there only;
  sp_qc and the portal import it (through `common.py`).
- Caches are keyed on inputs and versions: bump `VERSION` / `LABS_VERSION` (portal) or `BASE_VERSION` (sp_qc row
  cache) when a cached table's content changes. A concept's whole job is cached on those versions (`job_key` in
  `__main__.py`): a change to a step's output without a version bump is not rerun. Write caches atomically
  (`C.copy_atomic`, `C.parquet_ok`).
- One OMOP's failure is logged and skipped; it never stops the run.
- One folder per input: every output and cache of a run lives in `qc/<input name>/` (`C.resolve_run_dir`), never
  shared between inputs. New outputs go inside it.
- Anything over the whole input goes through the per-OMOP row cache and cached slim parquets (hashes, counts), never
  row-level strings in duckdb hash tables.
- LOINC groups: the landing table shows each concept's LOINC group(s), searchable. Only groups with more
  than one OMOP concept get their own page (and a row in a groups tab); a single-concept group is plain text on the
  concept row. The concept -> group map comes from the run's data (`GROUP_CONCEPT_ID`), not the table file. Group
  pages rerun the per-concept queries on the members' cached rows (never sum published tables) and are gated at
  group level, including against the concept pages and overlapping groups.

## Running many concepts (`run`)
- Cache as much as possible: whatever covers the whole input is built once per input in step 1, never from the set
  of concepts run so far; all per-concept work lives in the concept job, which runs whole or not at all.
- The schedule rests on measured estimates of each job's peak memory and time from its rows and threads (and SP ×
  years for time), with the constants in `__main__.py`. Each job is given its estimated memory, and the scheduler
  fills `--overbook` × `--memory-limit` with as many jobs as fit, the longest first, while enough memory is really
  free; failed jobs run again at once with more memory. The overbooking is tuned on R15 (1.3; 1.45 froze the VM):
  retune it with full runs (`--force`) at several values after a change to the estimates. Gains come
  from many concepts at once, not from more threads per job (most of a job is single-threaded pandas).
- The same estimates drive the progress bar (the schedule replayed, corrected by the finished jobs).
- `--test` is the calibration run and keeps its format: the same concepts, one at a time, seconds per step and peak
  memory into `logs/<time>/job_times.tsv`. After a change to a step's memory or time, rerun it (with the thread
  counts the scheduler uses) and refresh the constants.

## Page conventions
- Say "Service Provider" in page text, never "lab".
- Colours are CSS tokens on `:root` with dark-mode variants (`--s1..--s8` categorical, `--up` / `--down` for
  more / less than expected, `--other`, `--none`). Never hard-code hex colours in markup. Every page must work in
  light and dark mode and at phone width (no sideways page scroll).
- Every table is sortable, searchable when long, and paged (`data-limit`). Every chart has a short "How to read".
- `[hidden]` uses `display:none!important`; keep it when adding grid or flex containers.

## Testing
- Plant the portal's own privacy traps in the synthetic data (2-person groups, a 3-person lab, a 2-person year) and
  check they never appear.
- Check pages in a headless browser (screenshots in light, dark and phone width; no console errors).

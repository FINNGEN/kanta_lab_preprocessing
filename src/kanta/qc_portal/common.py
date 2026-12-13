"""Shared machinery of the QC portal's three steps (sp_qc, audit, portal): run folders, the per-OMOP row cache and its
aggregates (outcomes, LOINC groups, SP organisations), the Service Provider names (kanta.sp), the profiler, lazy
matplotlib. The privacy gating is kanta.privacy. The three steps import from here and kanta.privacy only, never from
each other.
"""
import csv
import json
import os
import re
import shutil
import time
from pathlib import Path

import numpy as np
import pandas as pd

from kanta import config
from kanta import sp as sp_names
from kanta.privacy import SKETCH, _explode
from kanta.runs import RAM_GB, latest_engine_output, run_file  # noqa: F401  (C.RAM_GB, C.latest_engine_output in the steps)


_T_START = time.perf_counter()  # the imports below (duckdb, pandas; matplotlib only when drawing) are timed


class _Lazy:
    """A module (or class) imported on first use: matplotlib takes ~1 s to import, and a --no-pdf job (most of
    run_qc_all.sh's) draws nothing."""

    def __init__(self, load):
        self._load, self._obj = load, None

    def __getattr__(self, name):
        if self._obj is None:
            self._obj = self._load()
        return getattr(self._obj, name)

    def __call__(self, *a, **k):
        if self._obj is None:
            self._obj = self._load()
        return self._obj(*a, **k)


def _mpl(what):
    import importlib

    import matplotlib as m
    m.use("Agg")
    importlib.import_module("matplotlib.ticker")
    mod, _, attr = what.partition(":")
    obj = importlib.import_module(mod)
    return getattr(obj, attr) if attr else obj


plt = _Lazy(lambda: _mpl("matplotlib.pyplot"))


ENGINE_DIR = config.ENGINE_RUNS_DIR


ORG_MAP = config.CODING_SYSTEM_MAP_FILE


# the engine's local snapshot of the harmonisation table (each engine run refreshes it); --harmonisation-table overrides
HARMONISATION_TABLE = config.HARMONISATION_TABLE_FILE


ORG_CODE = sp_names.ORG_CODE


# every output of one input in one folder: QC_ROOT/<input file name>/ (--run-dir), never mixed with another run's
QC_ROOT = config.QC_ROOT


RUN_PARTS = {"sp": "sp", "audit": "omop", "cache": "cache", "tables": "portal_tables", "site": "portal"}


BIN = 0.01  # log10 width of the residual and baseline bins


SP_ORGS = "sp_orgs_mk.parquet"  # SP x organisation x maakunta counts over the whole input (names)


BASE_VERSION = "r4"  # r4: + src_unit (the unit before injection, for audit.py)


# base column -> (engine output column, release column); the release has no pre-injection unit
COLUMNS = {
    "omop": ("harmonization_omop::OMOP_ID", "OMOP_CONCEPT_ID"), "sp": ("SERVICE_PROVIDER", "SERVICE_PROVIDER_ID"),
    "test": ("TEST_NAME_ABBREVIATION", "TEST_NAME"), "f": ("FINNGENID", "FINNGENID"),
    "dt": ("APPROX_EVENT_DATETIME", "APPROX_EVENT_DATETIME"), "sex": ("SEX", "SEX"), "age": ("EVENT_AGE", "EVENT_AGE"),
    "v": ("harmonization_omop::MEASUREMENT_VALUE", "MEASUREMENT_VALUE_HARMONIZED"),
    "v_raw": ("MEASUREMENT_VALUE", "MEASUREMENT_VALUE_CLEANED"), "unit": ("MEASUREMENT_UNIT", "MEASUREMENT_UNIT_CLEANED"),
    "unit_pre_inj": ("cleaned-pre-inj::MEASUREMENT_UNIT", None),
    "extracted": ("IS_VALUE_EXTRACTED", "IS_VALUE_EXTRACTED"), "qc_pass": ("QC_PASS", "QC_PASS"),
    "note": ("QC_NOTES", "QC_NOTES"), "outcome": ("TEST_OUTCOME", "TEST_OUTCOME"),
    "ref_low": ("REFERENCE_RANGE_LOWER_VALUE", "REFERENCE_RANGE_LOW_VALUE"),
    "ref_high": ("REFERENCE_RANGE_UPPER_VALUE", "REFERENCE_RANGE_HIGH_VALUE"),
    "ref_src": ("REFERENCE_RANGE_SOURCE", "REFERENCE_RANGE_SOURCE"),
    "org": ("CODING_SYSTEM_MAP", "CODING_SYSTEM_ORG"),  # organisation of the row's coding system: names the SP
    "mk": ("CODING_SYSTEM_MAAKUNTA", None),  # that organisation's maakunta (NA: private, or serving several regions)
    "h_unit": ("harmonization_omop::MEASUREMENT_UNIT", "MEASUREMENT_UNIT_HARMONIZED"),
    # results outside the value columns (outcome_counts only, not in the row cache): a '<x' / '>x' text, pos / neg
    "out_text": ("extracted::TEST_OUTCOME_TEXT", "TEST_OUTCOME_TEXT_EXTRACTED"),
    "is_pos": ("extracted::IS_POS", "OUTCOME_POS_EXTRACTED"),
    # the concept's LOINC group(s), ";"-joined (omop_groups only, not in the row cache)
    "grp": ("harmonization_omop::GROUP_CONCEPT_ID", "GROUP_CONCEPT_ID"),
    "grp_name": ("harmonization_omop::GROUP_CONCEPT_NAME", "GROUP_CONCEPT_NAME"),
}


REQUIRED = {"omop", "sp", "f", "dt", "sex", "age", "v", "v_raw"}  # the rest is left null when the input lacks it


KIND_TEXT = {  # one line per kind, for the report
    "step": "a lasting change in the lab's monthly median; 'limit changed too' points to a method change, "
            "'unchanged' to drift or a data problem",
    "episode": "a run of odd months that then returns to the lab's usual level",
    "shift": "the lab's level is off national (same sex and age) for years: often its patients, or its method",
    "outliers": "values outside the national fences (3 IQR on a log scale, same sex and age): normally very rare",
    "person_jump": "values far from the same person's other values of the test: wrong scale, wrong test, wrong person",
    "qc_fail": "rows failing the engine's own QC (QC_PASS = 0); the reason is in QC_NOTES",
    "outcome": "TEST_OUTCOME (H/L/N) disagrees with the row's own reference limits",
    "range": "the lab's typical adult limits differ from national by >= the range margin",
    "range_change": "the lab's typical limit changed from one year to the next",
    "location_shift": "the lab moved its results between numbers and outcome texts / pos-neg from one year to the next "
                      "(e.g. '<3' instead of a value): its numeric series changes for a reporting reason",
    "pos_rate": "the lab's share of positive results (extracted::IS_POS) differs from national by >= --pos-x",
    "outcome_shift": "the lab started or stopped sending TEST_OUTCOME (often only N, normal) from one year to the next: "
                     "its share of rows with an outcome changes for a reporting reason",
}


KIND_COLOR = {"step": "#d03b3b", "episode": "#ec835a", "shift": "#fab219", "range": "#6250d6", "outliers": "#e87ba4",
              "person_jump": "#8f8e86", "qc_fail": "#52514e", "outcome": "#1baf7a", "range_change": "#86b6ef",
              "location_shift": "#eb6834", "pos_rate": "#008300", "outcome_shift": "#9085e9"}


class Stages:
    """Wall time per stage of a run (always on: a few perf_counter calls), reported at the end; with --profile also a
    cProfile of the whole run. `with STAGES("detect raw"): ...` adds the block's time to that stage."""

    def __init__(self):
        self.t, self.n = {}, {}

    def add(self, name, sec):
        self.t[name] = self.t.get(name, 0.0) + sec
        self.n[name] = self.n.get(name, 0) + 1

    def __call__(self, name):
        stages = self

        class _Block:
            def __enter__(self):
                self.s = time.perf_counter()

            def __exit__(self, *exc):
                stages.add(name, time.perf_counter() - self.s)
        return _Block()

    def report(self, what):
        tot = time.perf_counter() - _T_START
        lines = [f"Time per stage ({what}; {tot:.1f}s in all, from the start of the imports):"]
        for k, v in sorted(self.t.items(), key=lambda kv: -kv[1]):
            lines.append(f"  {k:<34} {v:8.1f}s {100 * v / tot:5.1f}%" + (f"  ({self.n[k]}x)" if self.n[k] > 1 else ""))
        print("\n".join(lines), flush=True)


STAGES = Stages()


def start_profile(args):
    """--profile: a cProfile of the whole run (stopped and reported by end_profile)."""
    if not getattr(args, "profile", False):
        return None
    import cProfile
    pr = cProfile.Profile()
    pr.enable()
    return pr


def end_profile(pr, args, name):
    """The stage table; with --profile the 25 functions with the most own time and the 25 with the most cumulative
    time, and the raw profile in --cache/profile/<name>_<time>.prof (snakeviz / pstats)."""
    STAGES.report(name)
    if pr is None:
        return
    import io
    import pstats
    pr.disable()
    d = Path(args.cache) / "profile"
    d.mkdir(parents=True, exist_ok=True)
    f = d / f"{name}_{time.strftime('%Y%m%d_%H%M%S')}.prof"
    pr.dump_stats(f)
    for key in ("tottime", "cumulative"):
        out = io.StringIO()
        pstats.Stats(pr, stream=out).strip_dirs().sort_stats(key).print_stats(25)
        print(f"\nProfile, by {key} (top 25):\n" + "\n".join(out.getvalue().splitlines()[6:]), flush=True)
    print(f"\nProfile saved: {f}", flush=True)


t0 = time.time()


def log(msg):
    print(f"[{time.time() - t0:7.1f}s] {msg}", flush=True)


def wq_hist(bins, n, q):
    """Weighted quantile of binned values."""
    bins, n = np.asarray(bins, float), np.asarray(n, float)
    if n.sum() <= 0:
        return np.nan
    o = np.argsort(bins)
    cw = np.cumsum(n[o])
    return bins[o][min(np.searchsorted(cw, q * cw[-1]), len(bins) - 1)]


# The naming rule lives in kanta.sp (also a standalone script, run by wdl/engine.wdl), so
# the reports, the portal and the pipeline name the SPs the same way.
Labels = sp_names.Labels


def up_to_date(path, rows_dir):
    """--skip-done: the output exists and was written after the OMOP's rows were cached (a new input re-extracts the
    rows, so its outputs count as not done). Parameters and code changes are not checked: run without the flag then."""
    p = Path(path)
    if not p.exists():
        return False
    return not Path(rows_dir).exists() or p.stat().st_mtime >= Path(rows_dir).stat().st_mtime


def done_marker(cache, script, omop, sfx=""):
    """An OMOP's "done" stamp, written when a script finished it (with or without the PDF): --skip-done reads it
    (or the PDF, from runs before the stamps). In the cache, out of the folders the portal reads."""
    return Path(cache) / "done" / f"{script}_{omop}{sfx}"


def mark_done(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()


def resolve_sp_names(args):
    """--sp-names left unset: the run's own kanta_sp_names.tsv (kanta.report.sp_names, the WDL's sp_names output),
    next to --input or in its lookups/, so the reports name the Service Providers as the run does. Without one (a run
    outside the WDL), the names are counted over the input with the same rule, with a warning."""
    if getattr(args, "sp_names", None) is not None or getattr(args, "input", None) is None:
        return
    args.sp_names = run_file(Path(args.input), sp_names.OUT_NAME)
    if args.sp_names is None:
        log(f"WARNING Names: no {sp_names.OUT_NAME} next to {args.input} or in its lookups/: counted over the input "
            f"(same rule; pass --sp-names to use a table)")


def load_labels(args, rows):
    """The SP names: from --sp-names (sp_names.py's kanta_sp_names.tsv, e.g. the pipeline's) when given, else counted over
    the whole input into the row cache (SP_ORGS); per-OMOP organisations later only fill gaps."""
    if getattr(args, "sp_names", None):
        log(f"Names: service providers named from {args.sp_names}")
        return Labels.from_tsv(args.sp_names, args.org_map)
    labels = Labels(args.org_map)
    if (rows / SP_ORGS).exists():
        labels.add_orgs(pd.read_parquet(rows / SP_ORGS))
    return labels


def resolve_run_dir(args, parts):
    """The run folder of --input (--run-dir, default QC_ROOT/<input file name without .parquet>) and the folders inside it
    for the options in `parts` ({attribute: RUN_PARTS key}) left unset. The folder belongs to one input file: its
    input.json records the file (path, size, modification time) on first use, and a run whose --input is another file,
    or the same file rewritten since, stops (outputs of two runs never mix, whatever the caches think). Options given
    explicitly are used as they are. No --input: the one recorded in --run-dir, else the latest engine run. Returns the
    run folder (None when every part was given)."""
    if args.input is None:
        rec = Path(args.run_dir) / "input.json" if args.run_dir is not None else None
        args.input = (Path(json.loads(rec.read_text())["input"]) if rec is not None and rec.exists()
                      else latest_engine_output())
    if all(getattr(args, a) is not None for a in parts) and args.run_dir is None:
        return None
    if args.input is None:
        if args.run_dir is None:
            raise SystemExit(f"No engine output found in {ENGINE_DIR}: pass --input <engine_output>.parquet (or --run-dir)")
        want = None
    else:
        inp = Path(args.input).resolve()
        if not inp.is_file():
            raise SystemExit(f"{inp}: no such input file")
        st = inp.stat()
        want = {"input": str(inp), "size": st.st_size, "mtime": st.st_mtime}
    run = Path(args.run_dir) if args.run_dir is not None else QC_ROOT / Path(args.input).stem
    meta_p = run / "input.json"
    if meta_p.exists() and want is not None:
        have = json.loads(meta_p.read_text())
        if {k: have.get(k) for k in want} != want:
            same = have.get("input") == want["input"]
            raise SystemExit(
                f"{run} holds the QC of {have.get('input')} ({have.get('size')} bytes, modified "
                f"{time.strftime('%Y-%m-%d %H:%M', time.localtime(have.get('mtime') or 0))})"
                + ("; that file has been rewritten since" if same else f", not of {want['input']}")
                + f". Pass --run-dir <another folder> for this input, or delete {run} to start it over.")
    elif want is not None:
        run.mkdir(parents=True, exist_ok=True)
        meta_p.write_text(json.dumps(want, indent=1) + "\n")
    elif not meta_p.exists():
        raise SystemExit(f"{run}: not a QC run folder (no input.json); pass --input")
    for a, k in parts.items():
        if getattr(args, a) is None:
            setattr(args, a, run / RUN_PARTS[k])
    log(f"run folder: {run}")
    return run


def add_run_dir_arg(p):
    p.add_argument("--run-dir", type=Path, default=None,
                   help=f"Folder for every output of this input (reports, caches, portal); default {QC_ROOT}/<input file "
                        f"name>. It belongs to one input file: another file (or the same one rewritten) stops the run")


def sql_str(x):
    """A duckdb string literal (quotes doubled)."""
    return "'" + str(x).replace("'", "''") + "'"


def extract_query(inp, types, omops):
    """Engine (or release) columns -> the slim row columns: "NA" / '' -> null, numbers parsed whatever the input type,
    the person hashed; rows of the given OMOPs (None: every mapped one) with a value."""
    col = {k: next((c for c in cols if c and c in types), None) for k, cols in COLUMNS.items()}
    missing = sorted(k for k in REQUIRED if col[k] is None)
    if missing:
        raise SystemExit(f"{inp}: missing columns " + ", ".join(f"{COLUMNS[k][0]} / {COLUMNS[k][1]}" for k in missing))

    def s(k):  # cleaned string, or null
        if col[k] is None:
            return "cast(null as varchar)"
        return f"""nullif(nullif(trim(cast("{col[k]}" as varchar)), ''), 'NA')"""

    def num(k):
        return f"try_cast(replace({s(k)}, ',', '.') as double)"

    x = f"replace({s('v_raw')}, ',', '.')"
    if types[col["v_raw"]] in ("DOUBLE", "FLOAT"):  # a float prints as 7.2 / 100.0: drop the trailing zeros
        x = f"(case when strpos({x}, '.') > 0 then rtrim(rtrim({x}, '0'), '.') else {x} end)"
    flag = lambda k: (f"(case when lower({s(k)}) in ('1', 'true') then 1 when lower({s(k)}) in ('0', 'false') "  # noqa: E731
                      f"then 0 end)::utinyint")
    omop = f"try_cast({s('omop')} as bigint)"
    where = f"{omop} > 0" if omops is None else f"{omop} in ({', '.join(str(int(o)) for o in omops)})"
    return f"""
select {omop} omop, {s('sp')} sp, {s('test')} test,
       case when {s('f')} is not null then hash({s('f')}) end f,
       try_cast(substr({s('dt')}, 1, 4) as smallint) "year", try_cast(substr({s('dt')}, 6, 2) as tinyint) "month",
       (try_cast(substr({s('dt')}, 12, 2) as smallint) * 60 + try_cast(substr({s('dt')}, 15, 2) as smallint)) hm,
       isodow(try_cast(substr({s('dt')}, 1, 10) as date))::tinyint dow,
       (case lower({s('sex')}) when 'male' then 1 when 'm' then 1 when 'female' then 0 when 'f' then 0 end)::tinyint sex,
       try_cast({num('age')} as float) age, {num('v')} v, {num('v_raw')} v_raw, {s('unit')} unit,
       {"null::utinyint" if col["unit_pre_inj"] is None else f"({s('unit_pre_inj')} is null)::utinyint"} unit_missing,
       {s('unit_pre_inj')} src_unit,
       {flag('extracted')} extracted,
       (case when try_cast({x} as double) is null then null when strpos({x}, '.') > 0
             then length({x}) - strpos({x}, '.') else 0 end)::tinyint decimals,
       try_cast({s('qc_pass')} as tinyint) qc_pass, {s('note')} note, {s('outcome')} outcome,
       {num('ref_low')} ref_low, {num('ref_high')} ref_high, {s('ref_src')} ref_src, {s('org')} org,
       {s('h_unit')} h_unit
from read_parquet({sql_str(inp)})
where {where} and ({num('v')} is not null or {num('v_raw')} is not null)"""


def ensure_rows(omops, args, con):
    """The rows of `omops` (None: every OMOP) from --input, cached per OMOP under --cache/rows_<input name>/omop=<id>/.
    The OMOPs not cached yet are extracted together in one pass over the input (a partitioned write, no sort); the
    cache is dropped and rebuilt when the input file changes (size or mtime) or with --force-rows (once). Returns the folder."""
    inp = Path(args.input).resolve()
    if not inp.is_file():
        raise SystemExit(f"{inp}: no such input file")
    root = args.cache / f"rows_{inp.stem}"
    meta_p = root / "input.json"
    st = inp.stat()
    want = {"version": BASE_VERSION, "input": str(inp), "input_size": st.st_size, "input_mtime": st.st_mtime}
    meta = json.loads(meta_p.read_text()) if meta_p.exists() else {}
    drop = bool(getattr(args, "force_rows", False))
    if drop:
        args.force_rows = False  # at most once per run (ensure_rows is called again, e.g. by the outcome caches)
    if drop or {k: meta.get(k) for k in want} != want:
        if root.exists():
            log(f"Rows: {'--force-rows' if drop else 'the input changed'}: dropping the cached rows in {root}")
            shutil.rmtree(root)
        meta = dict(want, empty=[], all=False)
    root.mkdir(parents=True, exist_ok=True)
    names_p = root / SP_ORGS
    if not parquet_ok(names_p):
        # SP -> coding-system organisation (and its maakunta) counts over the whole input (only some rows of an SP carry
        # an organisation, and for a given OMOP maybe none: naming from one OMOP's rows leaves e.g. HUS unnamed)
        types = {r[0]: r[1] for r in con.sql(f"describe select * from read_parquet({sql_str(inp)})").fetchall()}
        q = sp_names.org_counts_sql(inp, types)
        if q:
            log(f"Rows: service provider names (SP x coding-system organisation x maakunta) from {inp.name} ...")
            copy_atomic(con, q, names_p)
    have = {p.name.split("=", 1)[1] for p in root.glob("omop=*")}
    if omops is None:
        todo = None if not meta["all"] else []
    else:
        todo = [o for o in omops if o not in have and o not in meta["empty"] and not meta["all"]]
    if todo == []:
        if not meta_p.exists():  # a new cache with nothing extracted yet (omop_counts): record its input
            meta_p.write_text(json.dumps(meta, indent=1) + "\n")
        log(f"Rows: cached ({root})")
        return root
    types = {r[0]: r[1] for r in con.sql(f"describe select * from read_parquet({sql_str(inp)})").fetchall()}
    part = root / ".part"
    got = []
    # one pass per batch of --extract-batch OMOPs: a partitioned write with thousands of partitions at once (--all)
    # made duckdb lose its own files
    batches = [None] if todo is None else [todo[i:i + args.extract_batch] for i in range(0, len(todo), args.extract_batch)]
    with cache_lock(root):
        for bi, batch in enumerate(batches):
            shutil.rmtree(part, ignore_errors=True)
            log(f"Rows: pass {bi + 1} of {len(batches)} over {inp.name} for " +
                ("every OMOP" if batch is None else f"{len(batch)} OMOP(s): {', '.join(batch[:12])}"
                 + (" ..." if len(batch) > 12 else "")))
            con.sql(f"copy ({extract_query(inp, types, batch)}) to {sql_str(part)} (format parquet, "
                    f"partition_by (omop), compression zstd)")
            for d in sorted(part.glob("omop=*")):
                o = d.name.split("=", 1)[1]
                shutil.rmtree(root / d.name, ignore_errors=True)
                os.replace(d, root / d.name)
                got.append(o)
            shutil.rmtree(part, ignore_errors=True)
    if todo is None:
        meta["all"] = True
    else:
        meta["empty"] = sorted(set(meta["empty"]) | (set(todo) - set(got)))
    meta_p.write_text(json.dumps(meta, indent=1) + "\n")
    log(f"Rows: {len(got)} OMOP(s) cached in {root}" + (f"; no rows for {', '.join(sorted(set(todo) - set(got)))}"
                                                         if todo and set(todo) - set(got) else ""))
    return root


class cache_lock:
    """One run at a time per row cache: a second run would wipe the first one's half-written files. A lock file with
    the process id; a stale one (that process is gone) is taken over."""

    def __init__(self, root):
        self.p = Path(root) / ".lock"

    def __enter__(self):
        if self.p.exists():
            try:
                pid = int(self.p.read_text().strip() or 0)
                os.kill(pid, 0)
                raise SystemExit(f"{self.p}: another sp_qc.py run (pid {pid}) is extracting into this cache; wait for "
                                 f"it to finish")
            except (ValueError, ProcessLookupError):
                pass  # stale
            except PermissionError:
                raise SystemExit(f"{self.p}: locked by another user's run")
        self.p.write_text(str(os.getpid()))
        return self

    def __exit__(self, *exc):
        self.p.unlink(missing_ok=True)


OMOP_GROUPS = "omop_groups.parquet"  # OMOP x LOINC group (id, name) as the run's rows carry them (portal.py)


def omop_groups(args, con):
    """Each OMOP's LOINC group(s), from the run's GROUP_CONCEPT_ID / GROUP_CONCEPT_NAME (";"-joined when several; only
    APPROVED rows carry one), split into one row per OMOP x group id with its name and rows n (private, for ordering:
    never published). One plain group-by over three columns of --input, cached next to the rows (rebuilt with them).
    An input without the columns (a run before the harmonisation table) gives an empty table."""
    root = ensure_rows([], args, con)  # checks the cache against the input (drops it when the input changed)
    p = root / OMOP_GROUPS
    if not parquet_ok(p):
        inp = Path(args.input).resolve()
        types = {r[0]: r[1] for r in con.sql(f"describe select * from read_parquet({sql_str(inp)})").fetchall()}
        col = {k: next((c for c in COLUMNS[k] if c and c in types), None) for k in ("omop", "grp", "grp_name")}
        if col["grp"] is None:
            log(f"Rows: {inp.name} has no {COLUMNS['grp'][0]} / {COLUMNS['grp'][1]} column: no LOINC groups")
            q = "select 0::bigint omop, ''::varchar grp, ''::varchar grp_name, 0::bigint n where false"
        else:
            s = lambda k: (f"""nullif(nullif(trim(cast("{col[k]}" as varchar)), ''), 'NA')""" if col[k]  # noqa: E731
                           else "cast(null as varchar)")
            log(f"Rows: LOINC groups per OMOP from {inp.name} ...")
            # per distinct (OMOP, ids, names) first (a handful per OMOP), then split the ";"-joined lists in step
            q = f"""
with c as (select try_cast({s('omop')} as bigint) omop, {s('grp')} g_ids, {s('grp_name')} g_names, count(*) n
           from read_parquet({sql_str(inp)}) where {s('grp')} is not null group by all),
     u as (select omop, n, unnest(string_split(g_ids, ';')) grp,
                  unnest(string_split(coalesce(g_names, ''), ';')) grp_name from c where omop > 0)
select omop, trim(grp) grp, any_value(nullif(trim(grp_name), '')) grp_name, sum(n)::bigint n
from u where trim(grp) not in ('', 'NA') group by 1, 2"""
        copy_atomic(con, q, p)
    return pd.read_parquet(p)


OUTCOMES = "outcomes_test.parquet"  # per OMOP x test name (audit.py, portal.py)


OMOP_PEOPLE = "omop_people.parquet"  # rows and exact people per OMOP over every row (portal.py)


OUTCOMES_SP = "outcomes_sp_year.parquet"  # per OMOP x SP x year (this script's "where the results are, by lab")


def outcome_counts(args, con, by_sp=False):
    """Where each OMOP's results are found, over every row of --input (the row cache keeps only rows with a value):
    per OMOP x test name (x SP x year with by_sp, not by test) x outcome class x location pattern x outcome text x
    pos/neg, rows n and
    a people sketch p; without by_sp also OMOP_PEOPLE: rows and exact people per OMOP (two-stage, no distinct state). A
    row's pattern combines "number" (a harmonized value) or "raw number" (a raw value only), "text"
    (extracted::TEST_OUTCOME_TEXT, e.g. '<3') and "pos/neg" (extracted::IS_POS 0 / 1), e.g. "number + text"; "nothing"
    when it has none. The outcome class oc is TEST_OUTCOME with HH / LL / AA merged into H / L / A: H, L, N, A, other
    (any other code), NA (none); a cache from before it is rebuilt. One pass over the input in two plain group-bys (per person first, then the sketch: no distinct
    state), sorted by OMOP (so that one OMOP's slice is read alone), cached next to the rows and rebuilt when the input
    changes (as the rows are). Returns the whole table, or with by_sp its path (read it per OMOP: location_data)."""
    root = ensure_rows([], args, con)  # checks the cache against the input (drops it when the input changed)
    p = root / (OUTCOMES_SP if by_sp else OUTCOMES)
    if parquet_ok(p):
        import pyarrow.parquet as pq
        if "oc" not in pq.read_schema(p).names:
            log(f"Rows: {p.name} has no outcome class (oc): rebuilding it")
            p.unlink()
    if not parquet_ok(p):
        inp = Path(args.input).resolve()
        types = {r[0]: r[1] for r in con.sql(f"describe select * from read_parquet({sql_str(inp)})").fetchall()}
        col = {k: next((c for c in cols if c and c in types), None) for k, cols in COLUMNS.items()}

        def s(k):
            return (f"""nullif(nullif(trim(cast("{col[k]}" as varchar)), ''), 'NA')""" if col[k]
                    else "cast(null as varchar)")
        num = lambda k: f"try_cast(replace({s(k)}, ',', '.') as double)"  # noqa: E731
        omop = f"try_cast({s('omop')} as bigint)"
        keys = ", k_sp, \"year\", oc" if by_sp else ", test, oc"
        oc_cls = (f"case when {s('outcome')} is null then 'NA' when upper({s('outcome')}) in ('H', 'HH') then 'H' "
                  f"when upper({s('outcome')}) in ('L', 'LL') then 'L' when upper({s('outcome')}) = 'N' then 'N' "
                  f"when upper({s('outcome')}) in ('A', 'AA') then 'A' else 'other' end")
        sp_cols = (f", {s('sp')} k_sp, try_cast(substr({s('dt')}, 1, 4) as smallint) \"year\", {oc_cls} oc" if by_sp
                   else f", coalesce({s('test')}, 'NA') test, {oc_cls} oc")
        log(f"Rows: where the results are (value, raw value, outcome text, pos/neg) per OMOP"
            f"{' x lab x year' if by_sp else ''} in {inp.name} ...")
        con.sql("set enable_progress_bar = true")
        copy_atomic(con, f"""
with r as (select {omop} omop{sp_cols}, case when {s('f')} is not null then hash({s('f')}) end f,
                  {num('v')} is not null hv, {num('v_raw')} is not null hr, lower({s('out_text')}) t,
                  try_cast({s('is_pos')} as tinyint) pos
           from read_parquet({sql_str(inp)}) where {omop} > 0),
d as (select omop{keys}, concat_ws(' + ', case when hv then 'number' when hr then 'raw number' end,
                             case when t is not null then 'text' end,
                             case when pos in (0, 1) then 'pos/neg' end) pattern,
             t, case when pos in (0, 1) then pos end pos, f, count(*) n
      from r group by all)
select omop{keys}, coalesce(nullif(pattern, ''), 'nothing') pattern, t, pos, f, n from d""", p.with_suffix(".tmp.parquet"))
        tmp = f"read_parquet({sql_str(str(p.with_suffix('.tmp.parquet')))})"
        if not by_sp:  # rows and exact people per OMOP, from the per-person stage (no distinct state)
            copy_atomic(con, f"""select omop, sum(r)::bigint "rows", count(f)::bigint people
                                 from (select omop, f, sum(n) r from {tmp} group by all) group by omop""",
                        root / OMOP_PEOPLE)
        copy_atomic(con, f"""select omop{keys}, pattern, t, pos, sum(n)::bigint n,
                                    min(f, {SKETCH}) filter (where f is not null) p
                             from {tmp} group by all order by omop""", p)
        p.with_suffix(".tmp.parquet").unlink()
        log(f"Rows: where the results are -> {p}")
    return p if by_sp else pd.read_parquet(p)


def location_data(omop, path, con):
    """One OMOP's slice of outcomes_sp_year.parquet (sorted by OMOP: the other row groups are skipped)."""
    return con.sql(f"select * from read_parquet({sql_str(str(path))}) where omop = {int(omop)}").df()


def sp_composition(args, con):
    """The results of every OMOP in the row cache (with --all: every OMOP with >= --min-rows rows, nearly all results),
    per SP x coding-system organisation x year: rows n and a people sketch p; and the exact people per SP. For the QC
    portal's lab pages: what the SP names are made of, and how it changed. Read from the cached rows (parsed, hashed,
    a few columns), not the engine output: one pass to SP x org x year x person, and both tables from that; cached next
    to the rows, rebuilt when the cached OMOPs change."""
    root = ensure_rows([], args, con)
    p_oy, p_pp, meta_p = root / "sp_org_year.parquet", root / "sp_people.parquet", root / "sp_composition.json"
    parts = sorted(root.glob("omop=*"))
    want = {"omops": len(parts), "mtime": max((part_mtime(p) or 0 for p in parts), default=0)}
    fresh = parquet_ok(p_oy) and parquet_ok(p_pp) and meta_p.exists() and json.loads(meta_p.read_text()) == want
    if not fresh and parts:
        src = f"read_parquet({sql_str(str(root / 'omop=*' / '*.parquet'))})"
        tmp = root / "sp_person.parquet"
        log(f"Rows: labs x coding-system organisation x year over the {len(parts)} cached OMOP(s) ...")
        con.sql("set enable_progress_bar = true")
        copy_atomic(con, f"select sp k_sp, org, year, f, count(*) n from {src} group by all", tmp)
        t = f"read_parquet({sql_str(str(tmp))})"
        copy_atomic(con, f"select k_sp, org, year, sum(n)::bigint n, min(f, {SKETCH}) filter (where f is not null) p "
                         f"from {t} group by all", p_oy)
        copy_atomic(con, f"select k_sp, count(*) people from (select k_sp, f from {t} where f is not null group by all) "
                         f"group by k_sp", p_pp)
        tmp.unlink()
        meta_p.write_text(json.dumps(want) + "\n")
        log(f"Rows: labs x organisation x year -> {p_oy}")
    if not parts:
        return (pd.DataFrame(columns=["k_sp", "org", "year", "n", "p"]), pd.DataFrame(columns=["k_sp", "people"]))
    return pd.read_parquet(p_oy), pd.read_parquet(p_pp)


def parquet_ok(p):
    """A finished parquet file: there, not empty, with a readable footer (an interrupted run can leave a 0-byte or
    cut-off file)."""
    if not p.exists() or p.stat().st_size == 0:
        return False
    try:
        import pyarrow.parquet as pq
        pq.read_metadata(p)
        return True
    except Exception:
        return False


def copy_atomic(con, sql, p):
    """duckdb `copy (sql) to p`, through p.part and a rename: an interrupted run leaves no half-written p."""
    tmp = Path(str(p) + ".part")
    tmp.unlink(missing_ok=True)
    con.sql(f"copy ({sql}) to {sql_str(tmp)} (format parquet)")
    os.replace(tmp, p)


def part_mtime(folder):
    files = list(Path(folder).glob("*.parquet"))
    return max(p.stat().st_mtime for p in files) if files else None


def spill_dir(cache, tag):
    """A duckdb temp_directory of this process's own: <cache>/duckdb/<tag>_<pid>/, removed when the process exits.
    duckdb names its spill files the same in every process (duckdb_temp_storage_DEFAULT-0.tmp, ...), so parallel jobs
    sharing one folder overwrite each other's spills (segmentation faults, or wrong results). Folders left by jobs
    that were killed (their process gone) are removed here."""
    import atexit
    root = Path(cache) / "duckdb"
    root.mkdir(parents=True, exist_ok=True)
    for d in root.iterdir():
        m = re.fullmatch(r".+_(\d+)", d.name)
        if d.is_dir() and m and int(m.group(1)) != os.getpid():
            try:
                os.kill(int(m.group(1)), 0)
            except ProcessLookupError:
                shutil.rmtree(d, ignore_errors=True)
            except (PermissionError, OverflowError):
                pass
    d = root / f"{tag}_{os.getpid()}"
    d.mkdir(exist_ok=True)
    atexit.register(shutil.rmtree, d, True)
    return d


def group_mode_p(df, keys, val):
    """Most common `val` per `keys` (rows weighted by n), with its share of the rows, and the people of the group
    (P_rows), at the mode (P_mode) and not at the mode (P_rest), from the sketches in `p`."""
    cols = keys + ["mode", "mode_n", "mode_share", "rows", "P_rows", "P_mode", "P_rest"]
    if df.empty:
        return pd.DataFrame(columns=cols)
    g = df.groupby(keys + [val], as_index=False)["n"].sum()
    g["rows"] = g.groupby(keys)["n"].transform("sum")
    top = g.sort_values("n", ascending=False).drop_duplicates(keys)
    top = top.assign(mode_share=top["n"] / top["rows"]).rename(columns={val: "mode", "n": "mode_n"})
    e = _explode(df, keys + [val], "p").merge(top[keys + ["mode"]], on=keys)
    # per person of a group: at the mode in any of its rows, and in all of them; then the group's people (P_rows), at
    # the mode (P_mode: any) and not at it (P_rest: not all), in one group-by instead of three filtered passes
    pp = e.assign(_at=e[val] == e["mode"]).groupby(keys + ["p"])["_at"].agg(["any", "all"])
    lv = list(range(len(keys)))
    pc = pd.DataFrame({"P_rows": pp.groupby(level=lv).size(), "P_mode": pp["any"].groupby(level=lv).sum(),
                       "P_rest": (~pp["all"]).groupby(level=lv).sum()}).clip(upper=SKETCH).reset_index()
    top = top.merge(pc, on=keys, how="left")
    for name in ("P_rows", "P_mode", "P_rest"):
        top[name] = top[name].fillna(0).astype(int)
    return top[cols]


LOC_CLASSES = ["number", "text", "pos/neg", "nothing"]


def loc_class(pattern):
    """A row's main location: a number when it has one (harmonized or raw), else pos / neg, else an outcome text."""
    p = str(pattern)
    return "number" if "number" in p else "pos/neg" if "pos/neg" in p else "text" if "text" in p else "nothing"


OC_CLASSES = ["H", "L", "N", "A", "other", "NA"]  # TEST_OUTCOME classes (outcome_counts: HH / LL / AA merged in)


# the old Usagi mapping table (LABfi.tsv, before harmonisationTable.tsv) -> the harmonisation table's column names
LEGACY_MAPPING_COLUMNS = {
    "TEST_NAME_ABBREVIATION": "TEST_NAME", "MEASUREMENT_UNIT": "MEASUREMENT_UNIT",
    "harmonization_omop::OMOP_ID": "concept_id", "harmonization_omop::OMOP_NAME": "concept_name",
    "harmonization_omop::OMOP_QUANTITY": "has_property", "harmonization_omop::MAPPING_STATUS": "mapping_status"}


_TABLE_COLUMNS = ["TEST_NAME", "MEASUREMENT_UNIT", "UNIT", "concept_id", "concept_name", "has_property",
                  "mapping_status", "HARMONISED_UNIT", "CONVERSION"]


_TABLES = {}


def harmonisation_table(table_file=None):
    """The columns the QC scripts use (_TABLE_COLUMNS, strings, empty -> "NA") of a harmonisationTable.tsv (default:
    the engine's local snapshot, HARMONISATION_TABLE), or of the old Usagi LABfi.tsv (names and quantities only: no
    unit fix, harmonised unit or conversion). Plain pandas, no kanta import, so it works under any python3. Raises
    when the file is missing or has neither layout."""
    path = Path(table_file or HARMONISATION_TABLE)
    if path not in _TABLES:
        t = pd.read_csv(path, sep="\t", dtype=str, keep_default_na=False, quoting=csv.QUOTE_NONE)
        if set(LEGACY_MAPPING_COLUMNS) <= set(t.columns):
            t = t[list(LEGACY_MAPPING_COLUMNS)].rename(columns=LEGACY_MAPPING_COLUMNS)
            t["UNIT"] = t["MEASUREMENT_UNIT"]
            t["HARMONISED_UNIT"] = t["CONVERSION"] = ""
            log(f"Names: {path} is an old Usagi mapping table: names and quantities only")
        missing = [c for c in _TABLE_COLUMNS if c not in t.columns]
        if missing:
            raise ValueError(f"{path}: not a harmonisation table (or old LABfi.tsv): no {missing}")
        _TABLES[path] = t[_TABLE_COLUMNS].replace("", "NA")
    return _TABLES[path]

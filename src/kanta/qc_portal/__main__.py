"""The QC portal in one command: the row cache, one job per OMOP concept, then the site.

  python -m kanta.qc_portal run [--input FILE] [--run-dir DIR] [--omop ID ...] [--min-rows N] [--test] [--jobs N]
                                [--site-only]

1. rows      one process: the OMOPs' rows into the row cache (one pass over the input), where-the-results-are, the SP
             names and the labs (Service Providers over every concept); cached, redone only when the input changes
2. concepts  one job per OMOP: sp_qc's checks (raw, x ULN, x LLN), the reference-range audit, then the portal's gated
             tables, all from the concept's rows loaded once. Longest first, each job with its predicted peak
             memory (1 GB + 0.8 GB per million rows), started when it fits in --memory-limit (the RAM but 2 GB);
             the failed ones again with 1.5x, then 2x their memory. Each step's cache is keyed on its inputs and settings, so a second run
             redoes only what changed.
3. site      the LOINC group tables, then the static site (kanta.qc_portal.portal), from every concept with tables

--test runs two concepts per order of magnitude of rows instead, one at a time (a quick check that measures each). Every
job's rows, seconds per step and peak memory go into the run's logs/<time>/job_times.tsv. --omop limits step 2
to those concepts; the site is still built from every concept with reports. Every output of a
run goes into one folder per input (config.QC_ROOT/<input name>/, or --run-dir); each job's log in its logs/ folder.
"""
import argparse
import contextlib
import json
import multiprocessing as mp
import os
import sys
import time
import traceback
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from pathlib import Path

# measured on R15 (2026-12-22: --test at 1 and 8 threads, and 1.6M / 12.2M-row concepts alone at 4, 15 and 32
# threads), with ~10% to spare
PEAK_GB = (1.2, 0.65, 0.08)  # a job's peak memory ~ 1.2 GB + 0.65 GB per million rows + 0.08 GB per thread
THREADS = ((1_000_000, 4), (5_000_000, 8))  # threads per job: 1, 4 from 1M rows, 8 from 5M (more: no faster)
# a job's seconds ~ a + b per million rows with a value + c per 1,000 SP-years, by its threads (R15 full run,
# 1,521 jobs, 2026-12-22, with others running alongside: scripts/tests/qc_refit.py)
TIME_S = {1: (5.1, 42.7, 17.9), 4: (20.2, 19.9, 13.5), 8: (0.0, 12.6, 15.1)}
RETRY = (1.5, 2.0)  # a failed concept again, right away, with this many times its memory (then once more)
ETA_PRIOR_S = 600.0  # the bar's correction counts as if 600 s of jobs had finished as predicted
FREE_GB = 3.0  # a job starts only while at least this much memory is actually free (overbooking's brake)
_W = {}  # the worker's state: its connection and the caches it reads (set by _init)


def parse_args(argv):
    from kanta.runs import RAM_GB, default_threads
    p = argparse.ArgumentParser(prog="python -m kanta.qc_portal run", description=__doc__.splitlines()[0],
                                epilog=__doc__.split("\n", 2)[2], formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", type=Path, default=None,
                   help="Engine output (or release) parquet; default: the input recorded in --run-dir, else the most "
                        "recent engine run")
    p.add_argument("--run-dir", type=Path, default=None, help="The run folder (default: QC_ROOT/<input name>)")
    p.add_argument("--omop", nargs="+", default=[], help="Only these OMOP ids in step 2 (space- or comma-separated)")
    p.add_argument("--min-rows", type=int, default=None,
                   help="Concepts with at least this many rows, every row counted (default: every concept)")
    p.add_argument("--test", action="store_true",
                   help="A quick run: two concepts per order of magnitude of rows (1,000 rows and up; with --min-rows, "
                        "from there), to check the run and to learn how long a concept of each size takes")
    p.add_argument("--jobs", type=int, default=None,
                   help="At most this many concepts at once (default: the CPUs; with --test 1, each with all the "
                        "memory, so that its time and peak memory are measured alone)")
    p.add_argument("--force", action="store_true",
                   help="Run every selected concept whole, cached or not (e.g. to measure them again with --test)")
    p.add_argument("--site-only", action="store_true", help="Skip steps 1 and 2: the site from the reports there are")
    p.add_argument("--memory-limit", type=float, default=round(max(1.0, RAM_GB - 2), 1),
                   help="Memory in GB for the jobs together (default: the RAM but 2 GB); each job gets its predicted "
                        "peak (PEAK_GB), and a job starts when its share fits")
    p.add_argument("--overbook", type=float, default=1.3,
                   help="Jobs may book up to this many times --memory-limit (a job is at its peak only briefly), "
                        "as long as at least FREE_GB of the machine's memory is actually free when one starts")
    p.add_argument("--threads", type=int, default=default_threads(),
                   help="duckdb threads of steps 1 and 3 (each concept job has its own: THREADS)")
    a = p.parse_args(argv)
    if a.jobs is None:
        a.jobs = 1 if a.test else max(1, os.cpu_count() or 1)
    a.omop = list(dict.fromkeys(o.strip() for x in a.omop for o in str(x).split(",") if o.strip()))
    if bad := [o for o in a.omop if not o.isdigit()]:
        p.error(f"--omop: not an OMOP id: {', '.join(bad)}")
    return a


def script_args(args, workers=1):
    """sp_qc's, the audit's and the portal's settings (their defaults), on this run's input, folder and share of the
    memory."""
    from kanta.qc_portal import audit, common as C, portal, sp_qc
    share = ["--memory-limit", f"{max(512, int(args.memory_limit * 1024 / workers))}MB",
             "--threads", str(max(1, args.threads // workers))]
    if args.input is not None:  # else the steps' own default: the input recorded in the run folder, or the latest run
        share += ["--input", str(args.input)]
    if args.run_dir is not None:
        share += ["--run-dir", str(args.run_dir)]
    sp = sp_qc.build_parser().parse_args(share)
    C.resolve_run_dir(sp, {"out": "sp", "cache": "cache"})
    au = audit.build_parser().parse_args(share)
    C.resolve_run_dir(au, {"out_dir": "audit", "cache": "cache"})
    # the jobs make every concept's tables (min-rows 0: their job key does not depend on the run's --min-rows); the
    # site step leaves out the ones under --min-rows
    po = portal.build_parser().parse_args(share + ["--min-rows", "0"])
    C.resolve_run_dir(po, {"cache": "cache", "sp_dir": "sp", "audit_dir": "audit", "tables": "tables", "out": "site"})
    return sp, au, po


def _init(args, workers):
    """A worker: its own duckdb connection (its share of the memory and threads, its own spill folder) and the caches
    the jobs read."""
    import duckdb

    from kanta.qc_portal import audit, common as C, portal, sp_qc
    from kanta.runs import duckdb_connect
    with open(os.devnull, "w") as quiet, contextlib.redirect_stdout(quiet):
        sp, au, po = script_args(args, workers)
        con = duckdb_connect(sp.memory_limit, sp.threads, C.spill_dir(sp.cache, "job"))
        try:  # a timestamp with a time zone prints in Finnish time (a plain string is read as it is)
            con.sql("set TimeZone = 'Europe/Helsinki'")
        except duckdb.Error:
            pass
        rows, loc_path, labels = sp_qc.setup(sp, con)
        outcomes = audit.setup(au, con)[1]
        portal.tables_context(po, con, own_con=True)  # the labs: built by run before the jobs, read here
        # duckdb draws its progress bar on the terminal itself (not through stdout, so not into the job's log): a bar
        # per query from several jobs at once says nothing, the job's log does
        con.sql("set enable_progress_bar = false")
        C.LOAD_MAX = C.load_max(args.memory_limit / workers)  # rows loaded once per concept, in its share of memory
    sp.force = au.force = po.force = True  # a job runs whole or not at all (job_key): its steps' caches are redone
    _W.update(force=args.force, sp=sp, au=au, po=po, con=con, rows=rows, loc_path=loc_path, labels=labels, outcomes=outcomes)


def _mem(key, path="/proc/self/status"):
    """A line of /proc/self/status or /proc/meminfo in MB (VmHWM: this process's peak, MemAvailable: the machine's
    free memory); None where there is no /proc."""
    try:
        for line in open(path):
            if line.startswith(key + ":"):
                return int(line.split()[1]) // 1024
    except OSError:
        pass
    return None


def _reset_peak():
    """Start this process's peak memory (VmHWM) over: each job is measured on its own (Linux; else a no-op)."""
    try:
        with open("/proc/self/clear_refs", "w") as f:
            f.write("5")
    except OSError:
        pass


JOB_VERSION = "j1"  # the concept job's own cache version (with the steps' versions in job_key)


def job_key(omop, sp, au, po):
    """What a concept's outputs depend on: the code versions of its steps, their settings (sp_qc's, the audit's, the
    portal's: sp, au, po), and the files they read (its rows, the whole-input caches, the labs, the harmonisation
    table), with their modification times."""
    from kanta.qc_portal import audit, common as C, portal, sp_qc
    skip = {"memory_limit", "threads", "force", "table_workers", "workers", "run_dir", "omop"}
    rows = sp.cache / f"rows_{Path(sp.input).resolve().stem}"
    files = [rows / C.OUTCOMES, rows / C.OUTCOMES_SP, rows / C.SP_ORGS, po.tables / "labs" / "meta.json",
             Path(au.harmonisation_table or C.HARMONISATION_TABLE), Path(sp.org_map), Path(po.population)]
    return {"versions": [JOB_VERSION, sp_qc.CACHE_VERSION, audit.CACHE_VERSION, audit.TABLES_VERSION,
                         audit.OUTCOMES_VERSION, C.BASE_VERSION, portal.VERSION, portal.LABS_VERSION],
            "settings": {n: {k: str(v) for k, v in sorted(vars(a).items()) if k not in skip}
                         for n, a in (("sp_qc", sp), ("audit", au), ("portal", po))},
            "rows": C.part_mtime(rows / f"omop={omop}") if (rows / f"omop={omop}").is_dir() else None,
            "files": {str(f): f.stat().st_mtime for f in files if f.exists()}}


def job_outputs(omop, sp, au, po):
    """The files a concept's job wrote, with their modification times (a job counts as done only while they are
    there, untouched)."""
    fs = [*sp.out.glob(f"sp_qc_{omop}_*"), *au.out_dir.glob(f"omop_{omop}_ref_audit*"),
          *(po.tables / f"omop_{omop}").glob("*")]
    return {str(f): f.stat().st_mtime for f in sorted(fs)}


def job_cached(omop, sp, au, po):
    """The concept's job finished last time with the same key and its outputs are still as it left them: nothing to
    do (the run leaves it out before starting any worker)."""
    kp = sp.cache / "jobs" / f"omop={omop}.json"
    if not kp.exists():
        return False
    old = json.loads(kp.read_text())
    return (old.get("key") == json.loads(json.dumps(job_key(omop, sp, au, po)))
            and old.get("outputs") == job_outputs(omop, sp, au, po))


def _job(omop, log_dir, gb, threads):
    """One concept, whole or not at all: when its key (job_key) and outputs match the last run's, nothing is done
    ("cached"); otherwise every step runs from its rows, its caches redone: sp_qc's checks, the audit, then the
    portal's gated tables from both, reading the concept's rows once (C.rows_src). Each step is logged, and skipped or
    failed on its own; the key is kept only when no step failed. Returns (omop, {step: "ok" / "skipped: why" /
    "left out: why" / "failed"}, seconds, {step: seconds}, cached)."""
    from kanta.qc_portal import audit, common as C, portal, sp_qc

    def tables():
        why = portal.table_job(omop)[1]
        if why:
            raise SystemExit(f"left out: {why}")
    t0, status, secs = time.time(), {}, {}
    sp, au, po = _W["sp"], _W["au"], _W["po"]
    kp = sp.cache / "jobs" / f"omop={omop}.json"
    if not _W["force"] and job_cached(omop, sp, au, po):  # (the run left the cached ones out already)
        return omop, {"job": "cached"}, time.time() - t0, {}, True
    key = job_key(omop, sp, au, po)
    kp.unlink(missing_ok=True)
    _W["con"].sql(f"set memory_limit = '{max(256, int(gb * 1024))}MB'")  # this job's share (run_jobs)
    _W["con"].sql(f"set threads = {threads}")
    C.LOAD_MAX = C.load_max(gb)  # its rows loaded once, when they fit in its share
    _reset_peak()
    steps = (("sp_qc", lambda: sp_qc.run_omop(omop, _W["sp"], _W["con"], _W["rows"], _W["loc_path"], _W["labels"])),
             ("audit", lambda: audit.audit_one(omop, _W["rows"], _W["au"], _W["con"], _W["outcomes"])),
             ("tables", tables))
    with open(Path(log_dir) / f"omop_{omop}.log", "w") as f, contextlib.redirect_stdout(f):
        for name, step in steps:
            s0 = time.time()
            try:
                step()
                status[name] = "ok"
            except SystemExit as e:  # stopped on purpose (e.g. no canonical range, a refused TSV)
                status[name] = f"skipped: {e}"
                print(f"OMOP {omop}: {name} skipped: {e}", flush=True)
            except Exception:
                status[name] = "failed"
                print(f"OMOP {omop}: {name} FAILED:\n{traceback.format_exc()}", flush=True)
            secs[name] = round(time.time() - s0, 1)
    secs["peak_mb"] = _mem("VmHWM")  # the job's peak memory (duckdb, pandas, the loaded rows)
    C.rows_src(_W["con"], None)  # the concept's loaded rows: freed
    if "failed" not in status.values():
        kp.parent.mkdir(parents=True, exist_ok=True)
        kp.write_text(json.dumps({"key": key, "outputs": job_outputs(omop, sp, au, po), "status": status}, indent=1)
                      + "\n")
    return omop, status, time.time() - t0, secs, False


def _rows(n):
    """A row count, short: 12.2M, 356k, 2252."""
    return f"{n / 1e6:.1f}M" if n >= 1e6 else f"{n / 1e3:.0f}k" if n >= 1e4 else str(int(n))


def _hms(sec):
    sec = int(sec)
    return f"{sec // 3600}h{sec % 3600 // 60:02d}m" if sec >= 3600 else f"{sec // 60}m{sec % 60:02d}s"


TIMES_COLS = ["date", "input", "omop", "rows", "value_rows", "sp_years", "workers", "threads", "memory_gb", "cpus", "ram_gb", "warm",
              "status", "sp_qc_s", "audit_s", "tables_s", "total_s", "pred_s", "peak_mb"]


def record_time(path, args, workers, gb, threads, omop, rows, vrows, spy, status, sec, secs, warm):
    """One finished concept job into the run's timings file (logs/<time>/job_times.tsv): its rows (every row, and
    those with a value), its SP x years, how many jobs ran at once when it started, its memory (GB: the predicted peak
    it was given) and threads, its predicted seconds alone (pred_s, need_s),
    whether the job was cached (warm: nothing to do), the seconds per step and its peak memory. Private: OMOP ids and
    row counts, never published."""
    from kanta.runs import RAM_GB
    row = {"date": time.strftime("%Y-%m-%dT%H:%M"), "input": Path(args.input).stem, "omop": omop, "rows": rows,
           "value_rows": vrows, "sp_years": spy, "workers": workers, "threads": threads,
           "memory_gb": round(gb, 1), "cpus": os.cpu_count(), "ram_gb": round(RAM_GB),
           "warm": int(warm), "status": "failed" if any(str(v).startswith("failed") for v in status.values()) else "ok",
           **{f"{k}_s": secs.get(k, "") for k in ("sp_qc", "audit", "tables")}, "total_s": round(sec, 1),
           "pred_s": round(need_s(vrows, spy if spy != "" else 0), 1), "peak_mb": secs.get("peak_mb") or ""}
    new = not path.exists()
    with open(path, "a") as f:
        if new:
            f.write("\t".join(TIMES_COLS) + "\n")
        f.write("\t".join(str(row[c]) for c in TIMES_COLS) + "\n")


def threads_for(rows):
    """A job's duckdb threads (THREADS): most of a job is single-threaded pandas, only a big concept's duckdb parts
    gain from a few more."""
    return max([1] + [n for at, n in THREADS if rows >= at])


def need_gb(rows, factor=1.0):
    """A job's predicted peak memory in GB (PEAK_GB, at threads_for's threads), times factor (the retries)."""
    return factor * (PEAK_GB[0] + PEAK_GB[1] * rows / 1e6 + PEAK_GB[2] * threads_for(rows))


def need_s(rows, spy, threads=None):
    """A job's predicted seconds (TIME_S, at its threads: threads_for's by default): the flag checks and the tables
    grow with an SP's years more than with its rows."""
    th = threads_for(rows) if threads is None else threads
    a, b, c = TIME_S[max([k for k in TIME_S if k <= th] or [min(TIME_S)])]
    return a + b * rows / 1e6 + c * (spy or 0) / 1e3


def replay(running, waiting, budget, jobs):
    """Seconds until the last job ends if the scheduler goes on as planned: running [(GB, seconds left)], waiting
    [(GB, seconds)] in the order it takes them; each time a job ends, the first waiting ones that fit in the memory
    left start (as run_jobs does)."""
    import heapq
    now, free = 0.0, budget - sum(g for g, _ in running)
    ends = [(s, g) for g, s in running]
    heapq.heapify(ends)
    left = list(waiting)
    while left or ends:
        while left and len(ends) < jobs:
            i = next((i for i, (g, _) in enumerate(left) if g <= free + 1e-6), None)
            if i is None:
                break
            g, s = left.pop(i)
            free -= g
            heapq.heappush(ends, (now + s, g))
        if not ends:
            break
        now, g = heapq.heappop(ends)
        free += g
    return now


def run_jobs(omops, n_rows, spy, args, log_dir, log, steps):
    """Step 2, the concepts not cached, the longest first (predicted seconds, need_s). Each job gets its predicted peak memory (need_gb; capped at
    --memory-limit) and threads by its size (threads_for); whenever a job ends, the largest waiting concepts that fit in the memory
    left start, at most --jobs at once (with --jobs 1 each gets all the memory). Each job has a worker of its own,
    so a job killed out of memory takes down only itself; it goes back first in line with RETRY times its memory.
    The window shows a progress bar (the time left: the schedule replayed with each job's
    predicted seconds, need_s, scaled by how the finished jobs compared with theirs; the largest concepts running;
    the memory given and in use), the failures and a summary at the end; a line per start and end goes to
    logs/<time>/schedule.log, every job into the run's timings file. Returns the OMOPs that failed every time."""
    import shutil
    from concurrent.futures.process import BrokenProcessPool

    from kanta.qc_portal import __main__ as this  # the workers find _init and _job under the module's import name
    from kanta.qc_portal.common import value_rows
    times = Path(log_dir) / "job_times.tsv"
    cached = [] if args.force else [o for o in omops if job_cached(o, *steps)]
    if cached:
        log(f"{len(cached)} concept(s) cached (their job key and outputs unchanged): nothing to do")
    todo = [o for o in omops if o not in cached]
    if not todo:
        return []
    rows_dir = args.run_dir / "cache" / f"rows_{Path(args.input).stem}"
    # the predictions use the rows a job works on: those with a value (its row cache), not every row
    vrows = {o: value_rows(rows_dir / f"omop={o}") for o in todo}
    todo.sort(key=lambda o: -need_s(vrows[o], spy.get(o)))  # the longest first: the short ones fill in around them
    budget, n_all, n_done = args.memory_limit, len(todo), [0]
    t0, tty, seen = time.time(), sys.stdout.isatty(), {"got": 0.0, "want": 0.0, "drawn": False, "step": -1}
    total_mb = _mem("MemTotal", "/proc/meminfo")  # the machine's memory in use: total - available (None: no /proc)
    use = {"top": 0.0}
    sched_p = Path(log_dir) / "schedule.log"
    results = {}  # omop -> (seconds, "ok" / "left out" / "failed"), the last try

    def note(msg):  # a line into schedule.log
        with open(sched_p, "a") as f:
            f.write(f"[{time.strftime('%H:%M:%S')} {_hms(time.time() - t0)}] {msg}\n")

    def say(msg):
        if seen["drawn"]:  # the bar's line cleared first
            sys.stdout.write("\r" + " " * shutil.get_terminal_size().columns + "\r")
            seen["drawn"] = False
        if msg:
            log(msg)

    def show(waiting, running, need):
        now = time.time()
        # how the finished jobs compared with their predictions, trusted as their predicted seconds add up (the first
        # small job alone must not rescale the whole run)
        r = min(3.0, max(0.5, (seen["got"] + ETA_PRIOR_S) / (seen["want"] + ETA_PRIOR_S)))
        sec = lambda o: r * need_s(vrows[o], spy.get(o))  # noqa: E731
        left = replay([(x[1], max(1.0, sec(x[0]) - (now - x[4]))) for x in running.values()],
                      [(need[o], sec(o)) for o in waiting], budget * (1 if args.jobs == 1 else args.overbook),
                      args.jobs)
        el = now - t0
        frac = el / (el + left) if el + left > 0 else 1.0
        given = sum(x[1] for x in running.values())
        avail = _mem("MemAvailable", "/proc/meminfo")
        in_use = (total_mb - avail) / 1024 if total_mb and avail is not None else None
        if in_use is not None:
            use["top"] = max(use["top"], in_use)
        big = sorted((x[0] for x in running.values()), key=lambda o: -n_rows.get(o, 0))
        names = ", ".join(f"{o} {_rows(n_rows.get(o, 0))}" for o in big[:2]) + (f", +{len(big) - 2}" if len(big) > 2 else "")
        line = (f"{n_done[0]}/{n_all} done, {_hms(el)} so far, ~{_hms(left)} left; {len(running)} running"
                + (f" ({names})" if names else "") + f", {given:.1f} of {budget:g} GB given"
                + (f", {in_use:.1f} GB in use" if in_use is not None else ""))
        if tty:
            w = shutil.get_terminal_size().columns
            bar = "█" * int(frac * 30)
            sys.stdout.write(("\r" + f"concepts ▕{bar:<30}▏ {frac:4.0%} {line}")[:w + 1].ljust(w + 1))
            sys.stdout.flush()
            seen["drawn"] = True
        elif int(frac * 20) > seen["step"]:
            seen["step"] = int(frac * 20)
            log(f"progress {frac:.0%}: {line}")

    def new_slot():
        """A worker of its own: a job killed (e.g. out of memory) takes down only its own slot, not the others."""
        return ProcessPoolExecutor(1, mp_context=mp.get_context("spawn"), initializer=this._init, initargs=(args, 1))

    def need_of(o, tries):
        return budget if args.jobs == 1 else min(budget, need_gb(vrows[o], ([1.0] + list(RETRY))[tries]))

    tries = {o: 0 for o in todo}  # failed tries so far: the next one gets RETRY[tries - 1] times the memory
    need = {o: need_of(o, 0) for o in todo}
    waiting, running, failed = list(todo), {}, []
    slots, idle = [None] * args.jobs, list(range(args.jobs))[::-1]
    log(f"{n_all} concept(s), longest first, in {budget:g} GB (booked up to {args.overbook:g}x), at most {args.jobs} "
        f"at once; each start and end in {sched_p}")
    try:
        while waiting or running:
            free = budget * (1 if args.jobs == 1 else args.overbook) - sum(r[1] for r in running.values())
            avail = _mem("MemAvailable", "/proc/meminfo")
            avail = avail / 1024 if avail is not None else None
            while waiting and idle:
                o = next((o for o in waiting if need[o] <= free + 1e-6), None)
                if o is None:
                    break  # the longest waiting need more than is booked free: wait for a job to end
                if running and avail is not None and avail < FREE_GB + need[o] / 2:
                    break  # the machine is short of memory right now (jobs at their peaks): wait
                waiting.remove(o)
                s = idle.pop()
                if slots[s] is None:
                    slots[s] = new_slot()
                th = threads_for(vrows[o])
                running[slots[s].submit(this._job, o, log_dir, need[o], th)] = (o, need[o], th, len(running) + 1,
                                                                                 time.time(), s)
                free -= need[o]
                if avail is not None:
                    avail -= need[o] / 2  # started in this pass, not grown yet: count half its peak as taken
                note(f"start OMOP {o} ({n_rows.get(o, 0):,} rows), {need[o]:.1f} GB, {th} thread(s); "
                     f"{len(running)} running, {sum(r[1] for r in running.values()):.1f} GB given")
            show(waiting, running, need)
            done, _ = wait(running, timeout=5, return_when=FIRST_COMPLETED)
            for fut in done:
                o, gb, th, at_once, _, s = running.pop(fut)
                try:
                    omop, status, sec, secs, warm = fut.result()
                except BrokenProcessPool:  # its worker was killed: that slot gets a new one
                    slots[s].shutdown(wait=False, cancel_futures=True)
                    slots[s] = None
                    omop, status, sec, secs, warm = o, {"job": "failed: its worker died"}, 0.0, {}, False
                idle.append(s)
                record_time(times, args, at_once, gb, th, omop, n_rows.get(omop, 0),
                            vrows[omop], spy.get(omop, ""), status, sec, secs, warm)
                bad = any(str(v).startswith("failed") for v in status.values())
                if not bad:
                    n_done[0] += 1
                    seen["got"] += sec
                    seen["want"] += need_s(vrows[omop], spy.get(omop))
                peak = f", peak {secs['peak_mb'] / 1024:.1f} GB" if secs.get("peak_mb") else ""
                text = ", ".join(f"{k} {v.split(':')[0]}" for k, v in status.items())
                end = (f"OMOP {omop} ({n_rows.get(omop, 0):,} rows): {text} in {_hms(sec)}, {gb:.1f} GB given{peak}")
                note(f"[{n_done[0]}/{n_all}] {end}")
                results[omop] = (sec, "failed" if bad else "left out" if any(
                    str(v).startswith(("left out", "skipped")) for v in status.values()) else "ok")
                if bad and tries[omop] < len(RETRY):  # again right away, first in line, with more memory
                    tries[omop] += 1
                    need[omop] = need_of(omop, tries[omop])
                    waiting.insert(0, omop)
                    say(f"failed: {end}; again with {RETRY[tries[omop] - 1]:g}x the memory "
                        f"(log: {Path(log_dir) / f'omop_{omop}.log'})")
                elif bad:
                    failed.append(omop)
                    say(f"FAILED {end}, {len(RETRY) + 1} tries (log: {Path(log_dir) / f'omop_{omop}.log'})")
    finally:
        for ex in slots:
            if ex is not None:
                ex.shutdown(cancel_futures=True)
    say("")
    kinds = [k for _, k in results.values()]
    log(f"step 2 done in {_hms(time.time() - t0)}: {kinds.count('ok')} ok, {kinds.count('left out')} with a step "
        f"skipped or left out, {kinds.count('failed')} failed")
    slow = sorted(results.items(), key=lambda kv: -kv[1][0])[:3]
    log("  slowest: " + ", ".join(f"{o} ({_rows(n_rows.get(o, 0))} rows) {_hms(s)}" for o, (s, _) in slow))
    if total_mb:
        log(f"  memory: at most {use['top']:.1f} GB of the machine's {total_mb / 1024:.0f} GB in use "
            f"(budget {budget:g} GB, booked up to {args.overbook:g}x)")
    log(f"  each start and end: {sched_p}; timings (seconds per step, memory given, peak): {times}")
    return failed


def test_omops(n_rows, min_rows=1000, per_decade=2):
    """--test: a few concepts of every size, `per_decade` per order of magnitude of rows from min_rows up (the ones a
    third and two thirds of the way through that decade's concepts, by rows), so that one quick run checks small and
    large concepts alike and gives the timings file a time for each size."""
    by = {}
    for o, n in n_rows.items():
        if n >= min_rows:
            by.setdefault(len(str(n)), []).append((n, o))
    pick = []
    for d in sorted(by):
        c = sorted(by[d])
        idx = sorted({min(len(c) - 1, (k + 1) * len(c) // (per_decade + 1)) for k in range(per_decade)})
        pick += [c[i][1] for i in idx]
    return pick


def run(argv):
    import duckdb

    from kanta.qc_portal import common as C, portal
    from kanta.runs import duckdb_connect
    args = parse_args(argv)
    log = C.log
    test_min = args.min_rows if args.min_rows is not None else 1000
    args.min_rows = args.min_rows or 0
    with open(os.devnull, "w") as quiet, contextlib.redirect_stdout(quiet):
        sp, au, po = script_args(args)
    log(f"run folder: {sp.cache.parent}")
    sp.out.mkdir(parents=True, exist_ok=True)
    au.out_dir.mkdir(parents=True, exist_ok=True)
    args.input, args.run_dir = Path(sp.input).resolve(), sp.cache.parent
    with open(os.devnull, "w") as quiet, contextlib.redirect_stdout(quiet):
        sp, au, po = script_args(args)  # again, on the resolved input and folder: as the workers see them (job keys)
    min_rows = args.min_rows
    failed = []
    if not args.site_only:
        log_dir = args.run_dir / "logs" / time.strftime("%Y%m%d_%H%M%S")
        log_dir.mkdir(parents=True, exist_ok=True)
        con = duckdb_connect(sp.memory_limit, sp.threads, C.spill_dir(sp.cache, "rows"))
        try:
            con.sql("set TimeZone = 'Europe/Helsinki'")
        except duckdb.Error:
            pass
        n = C.outcome_counts(sp, con).groupby("omop")["n"].sum()  # every row counts (pos / neg concepts too)
        n_rows = {str(o): int(x) for o, x in n.items()}
        omops = (args.omop or (test_omops(n_rows, test_min) if args.test else
                               [o for o, x in sorted(n_rows.items(), key=lambda kv: -kv[1]) if x >= min_rows]))
        C.ensure_rows(omops, sp, con)
        loc = C.outcome_counts(sp, con, by_sp=True)
        # SP x years per OMOP (the flag checks' work grows with them): into the timings
        spy = {str(o): int(n) for o, n in con.sql(
            f"""select omop, count(*) from (select distinct omop, k_sp, "year" from read_parquet({C.sql_str(str(loc))})
                where k_sp is not null and "year" is not null) group by omop""").fetchall()}
        portal.tables_context(po, con)  # the labs (Service Providers over every concept): the jobs read them
        con.close()
        log(f"{len(omops)} concept(s), {sum(n_rows.get(o, 0) for o in omops):,} rows; logs in {log_dir}")
        failed = run_jobs(sorted(omops, key=lambda o: -n_rows.get(o, 0)), n_rows, spy, args, log_dir, log,
                          (sp, au, po))
    portal.main(["--run-dir", str(args.run_dir), "--input", str(args.input), "--min-rows", str(min_rows),
                 "--memory-limit", f"{int(args.memory_limit * 1024)}MB", "--threads", str(args.threads)])
    if failed:
        log(f"{len(failed)} concept(s) failed every time (see their logs): {', '.join(failed)}")
        return 1
    return 0


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0] in ("-h", "--help"):
        print(__doc__)
        return 0 if argv else 2
    if argv[0] != "run":
        print(f"unknown command {argv[0]!r}: run (python -m kanta.qc_portal run --help)", file=sys.stderr)
        return 2
    return run(argv[1:])


if __name__ == "__main__":
    sys.exit(main())

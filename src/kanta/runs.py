"""Engine runs in the data environment, and the duckdb setup the scripts share.

An engine run is a folder <prefix>_<YYYY_MM_DD>/ under config.ENGINE_RUNS_DIR holding <same>.parquet (the main output),
<same>_RELEASE.parquet, <same>_errors.parquet, <same>_unit_lookup.tsv and the side outputs. Scripts default their
--input to the latest one.
"""

import os
import time
from pathlib import Path

from kanta import config

RUN_GLOB = "*_[0-9][0-9][0-9][0-9]_[0-9][0-9]_[0-9][0-9]"


def latest_engine_output(engine_dir: Path | None = None, suffix: str = "") -> Path | None:
    """The most recent engine output: <engine_dir>/<run>/<run><suffix>.parquet of the run with the latest date in its
    folder name (ties: the newest file), or None if there is none. suffix "" is the main output, "_RELEASE" the
    release file. engine_dir defaults to config.ENGINE_RUNS_DIR."""
    engine_dir = Path(engine_dir or config.ENGINE_RUNS_DIR)
    if not engine_dir.is_dir():
        return None
    runs = [(d.name[-10:], f.stat().st_mtime, f) for d in engine_dir.glob(RUN_GLOB)
            if (f := d / f"{d.name}{suffix}.parquet").is_file()]
    return max(runs)[2] if runs else None


def run_file(engine_output: Path, name: str) -> Path | None:
    """A file the pipeline wrote for this engine run: next to its parquet, or in the run folder's lookups/ (where
    scripts/release/copy_outputs.py puts the WDL's lookup tables); None if neither has it."""
    d = Path(engine_output).resolve().parent
    return next((f for f in (d / name, d / "lookups" / name) if f.is_file()), None)


def input_column(names, engine_col: str) -> str | None:
    """The column of an engine output or release file (whose column names are `names`) holding engine_col: engine_col
    itself, else its release name (config.OUTPUT_COLUMNS), else None."""
    release_col = config.OUTPUT_COLUMNS.get(engine_col, (None, engine_col))[1]
    return next((c for c in (engine_col, release_col) if c in names), None)


def ram_gb() -> float:
    """The machine's RAM in GB (16 when it can't be read)."""
    try:
        return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30
    except (ValueError, OSError, AttributeError):
        return 16.0


RAM_GB = ram_gb()


def memory_limit(fraction: float = 0.5) -> str:
    """A duckdb memory limit of `fraction` of the RAM, e.g. "8GB" (the data VM has 16 GB and freezes when it runs
    out: keep about half)."""
    return f"{int(RAM_GB * fraction)}GB"


def default_threads() -> int:
    """duckdb threads: the CPUs this process may use (taskset, container limits), at most one per 2 GB of RAM, since
    each thread adds to the peak memory. 8 on the 16 GB data VM, 16 on a 32-CPU 32 GB machine."""
    return max(1, min(os.process_cpu_count() or 1, int(RAM_GB // 2)))


def add_duckdb_args(parser, fraction: float = 0.5) -> None:
    """--memory-limit and --threads, with the defaults above."""
    parser.add_argument("--memory-limit", default=memory_limit(fraction),
                        help=f"duckdb memory limit; it spills beyond it (default: {int(fraction * 100)}%% of RAM, "
                             f"here {memory_limit(fraction)})")
    parser.add_argument("--threads", type=int, default=default_threads(),
                        help=f"duckdb threads (default: the CPUs, at most one per 2 GB of RAM; here {default_threads()})")


def duckdb_connect(memory_limit: str | None = None, threads: int | None = None, temp_directory: Path | str | None = None,
                   db: Path | str | None = None, keep_order: bool = False):
    """A duckdb connection (in memory, or on disk at db) with the memory limit, threads and spill folder set (each only
    when given), and preserve_insertion_order off unless keep_order (it saves memory)."""
    import duckdb

    con = duckdb.connect(str(db)) if db else duckdb.connect()
    if memory_limit:
        con.sql(f"set memory_limit = '{memory_limit}'")
    if threads:
        con.sql(f"set threads = {int(threads)}")
    if temp_directory:
        Path(temp_directory).mkdir(parents=True, exist_ok=True)
        con.sql(f"set temp_directory = '{temp_directory}'")
    if not keep_order:
        con.sql("set preserve_insertion_order = false")
    return con


def elapsed_log():
    """A log function that prefixes each line with the seconds since it was made: [   12.3s] message."""
    t0 = time.time()
    return lambda msg: print(f"[{time.time() - t0:7.1f}s] {msg}", flush=True)

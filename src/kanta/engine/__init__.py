import logging
import math
import multiprocessing as mp
import os
import shutil
import tempfile
import time
import warnings
from functools import partial
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
from tqdm import tqdm

from kanta import config, log_utils, privacy
from kanta.engine import chunking, pipes, reference_data
from kanta.engine.filters import EMPTY_SCHEMA, ErrorSink
from kanta.refs import lock as refs_lock
from kanta.runs import check_safe_write

logger = logging.getLogger(__name__)

# The tables of engine/data/ that are ours (learned or curated: git keeps their versions), so not in the refs lock. Any
# other file there must have a lock row, or the run stops.
OWN_TABLES = {config.AB_LIMITS_FILE, config.OMOP_QC_FILE, config.POS_TEXT_MAP_FILE, config.REF_TEXT_LIMITS_FILE}


def check_pinned_tables() -> dict[str, dict[str, str]]:
    """The engine's rows of the refs lock (files in engine/data/), after checking them. The external tables are
    committed snapshots: no download during a run. A file that doesn't match the lock, or has no row in it, stops the
    run (update it with `python -m kanta.refs fetch`); unit_mapping, edited here, is checked from its freeze date on."""
    rows = {name: e for name, e in refs_lock.read_lock().items() if e["path"].startswith("engine/data/")}
    known = OWN_TABLES | {refs_lock.file_of(e) for e in rows.values()}
    if unpinned := [p.name for p in log_utils.table_files() if p not in known and not p.name.startswith(".")]:
        raise RuntimeError(f"Not in the refs lock {config.REFS_LOCK_FILE.name}: {', '.join(unpinned)}. A table from "
                           "outside needs its lock row (python -m kanta.refs verify; restore the lock with git); one "
                           "of our own goes in OWN_TABLES (kanta.engine)")
    refs_lock.verify(rows)
    return rows


def main(
    input_file: Path,
    output_file: Path,
    errors_file: Path,
    tmp_dir: Path,
    *,
    release_file: Path,
    is_test_run=False,
    n_workers=1,
    chunk_size=chunking.N_LINES_PER_CHUNK,
):
    # Setup
    configure_pandas()

    # Per-run pickle cache for reference tables, populated below by warm_all().
    cache_dir = tmp_dir / "refcache"
    cache_dir.mkdir()
    reference_data.set_cache_dir(cache_dir)

    reference_data.set_input_file(input_file)
    for name, e in check_pinned_tables().items():
        if e["source"] == refs_lock.INTERNAL_SOURCE:
            logger.info(f"Reference {name}: {e['path']}, edited in this repo, frozen from {e['frozen_from']}"
                        + (f", sha256 {e['sha256'][:12]}" if e["sha256"] else ""))
            continue
        logger.info(f"Reference {name}: pinned snapshot {e['path']}, sha256 {e['sha256'][:12]} "
                    f"(no download; fetched {e['fetched']} by kanta.refs from {e['source']})")

    # Load every reference table once, up front, before workers start.
    reference_data.warm_all()

    # The run's unit lookup: every unit spelling, what each cleaning step makes of it, its records and people:
    # <prefix>_unit_lookup.tsv. Only spellings of at least privacy.MIN_N people, so the file can be shared; the run
    # itself uses every spelling.
    unit_lookup = reference_data.get_unit_lookup()
    lookup_file = output_file.with_name(output_file.stem + "_unit_lookup.tsv")
    shown = unit_lookup[unit_lookup["n_people"] >= privacy.MIN_N]
    shown.to_csv(lookup_file, sep="\t")
    logger.info(f"Unit lookup: {len(shown)} of {len(unit_lookup)} spellings (>= {privacy.MIN_N} people) "
                f"-> {lookup_file}")

    chunks_dir = tmp_dir / "chunks"
    chunks_dir.mkdir()

    errors_dir = tmp_dir / "errors"
    errors_dir.mkdir()

    release_dir = tmp_dir / "release"
    release_dir.mkdir()

    # Counts rows actually consumed (only the first chunk under --test), for the
    # row-conservation check below.
    n_input_rows = [0]

    def _counted_chunks(iterable):
        for indexed_chunk in iterable:
            n_input_rows[0] += len(indexed_chunk[1])
            yield indexed_chunk

    iter_indexed_chunks = _counted_chunks(
        chunking.chunk_iterator(input_file, is_test_run=is_test_run, chunk_size=chunk_size)
    )
    num_rows = pq.ParquetFile(input_file).metadata.num_rows
    total_chunks = 1 if is_test_run else math.ceil(num_rows / chunk_size)
    logger.info(f"Input: {num_rows:,} rows -> {total_chunks:,} chunks of up to {chunk_size:,} rows each")

    process_func = partial(
        process_chunk,
        chunks_dir=chunks_dir,
        errors_dir=errors_dir,
        release_dir=release_dir,
    )

    chunking_start = time.perf_counter()
    if n_workers > 1:
        process_in_parallel(
            process_func, iter_indexed_chunks, n_workers=n_workers, total=total_chunks, cache_dir=cache_dir
        )
    else:
        for indexed_chunk in tqdm(iter_indexed_chunks, total=total_chunks, desc="Processing chunks"):
            process_func(indexed_chunk)
    logger.info(f"Processed {total_chunks:,} chunks in {log_utils.format_duration(time.perf_counter() - chunking_start)}")

    chunking.concatenate_chunks(chunks_dir, output_file)
    chunking.concatenate_chunks(errors_dir, errors_file, empty_schema=EMPTY_SCHEMA)
    chunking.concatenate_chunks(release_dir, release_file)

    # Every input row must land in exactly one of output_file or errors_file.
    n_output = pq.ParquetFile(output_file).metadata.num_rows
    n_errors = pq.ParquetFile(errors_file).metadata.num_rows
    logger.info(f"Output: {n_output:,} rows + {n_errors:,} dropped/errored = {n_output + n_errors:,}")
    assert n_input_rows[0] == n_output + n_errors, (
        f"Row count mismatch: {n_input_rows[0]:,} input rows but {n_output:,} output + "
        f"{n_errors:,} errors = {n_output + n_errors:,} rows — rows were lost or duplicated"
    )


def process_in_parallel(
    func, indexed_chunks, *, n_workers: int, cache_dir: Path, total: int | None = None
):
    """Process the chunks in parallel using `n_workers` spawned processes."""
    # Explicitly use the "spawn" method to create workers for consistent behavior across OSes
    # and Python versions.
    ctx = mp.get_context("spawn")

    # Setting the `initializer` here is required since we used the "spawn" method above to
    # start workers: they start with no configuration, so we must provide it (pandas options,
    # and where to find the reference-data pickle cache main() already populated).
    #
    # NOTE(Vincent 2026-06-17):
    # It looks like `multiprocessing.Pool` has a non-trivial silent failure mode: if a
    # worker process get OOM-killed (i.e. because available memory is low) then the killed
    # worker will fail silently and the Pool will hang forever.
    # IMHO we should leave as it is for now and make sure to monitor memory usage. The future
    # rewrite to Polars will remove the use of `multiprocessing` and this problem.
    # See: https://bugs.python.org/issue22393
    with ctx.Pool(n_workers, initializer=init_worker, initargs=(cache_dir,)) as pool:
        for _result in tqdm(
            pool.imap_unordered(func, indexed_chunks), total=total, desc="Processing chunks"
        ):
            # Consume the iterator, discard the result since it's written to disk.
            pass


def init_worker(cache_dir: Path) -> None:
    """Pool initializer for spawned worker processes: applies the pandas config (spawn doesn't
    inherit it) and points this worker at the per-run reference-data pickle cache that main()
    already populated via reference_data.warm_all(), before any worker started.
    """
    configure_pandas()
    reference_data.set_cache_dir(cache_dir)


def configure_pandas():
    """Set preferred Pandas behavior via options.

    IMPORTANT: This function must be called when initializing workers for multiprocessing, since
    creating them with the 'spawn' method doesn't carry over the Pandas configuration.
    """
    # Treat NaN (a real float value) and NA (a missing value) as distinct.
    pd.options.future.distinguish_nan_and_na = True

    # Default to the pyarrow engine for all Parquet reads/writes, so we don't have to pass
    # engine="pyarrow" on every call.
    pd.options.io.parquet.engine = "pyarrow"

    # Chained assignment (e.g. `df[df["A"] > 0]["B"] = 1`) silently no-ops under
    # Copy-on-Write — promote pandas' warning to a hard error instead. Use `.loc`/`.iloc`
    # to assign correctly.
    warnings.filterwarnings("error", category=pd.errors.ChainedAssignmentError)


def process_chunk(
    indexed_chunk: tuple[int, pd.DataFrame],
    chunks_dir: Path,
    errors_dir: Path,
    release_dir: Path,
) -> Path:
    chunk_index, df_chunk = indexed_chunk

    errors = ErrorSink()
    df_chunk = pipes.run_all(df_chunk, errors)

    if errors.frames:
        errors_df = pd.concat(errors.frames, ignore_index=True)
        chunking.write_chunk(errors_df, errors_dir, chunk_index)

    chunking.write_chunk(pipes.build_release(df_chunk), release_dir, chunk_index)

    return chunking.write_chunk(df_chunk, chunks_dir, chunk_index)


def add_args(parser) -> None:
    """The engine's run options (its CLI: python -m kanta.engine)."""
    parser.add_argument("--test", action="store_true",
                        help="Process only the first chunk (useful for debugging). This overwrites --n-workers to 1.")
    parser.add_argument("--n-workers", type=int, default=os.process_cpu_count() or 1,
                        help="Number of worker processes used to process chunks in parallel. Defaults to the number "
                             "of available CPUs. Use 1 to run serially (useful for debugging).")
    parser.add_argument("--chunk-size", type=int, default=chunking.N_LINES_PER_CHUNK,
                        help=f"Number of rows per chunk when streaming the input Parquet file. Defaults to "
                             f"{chunking.N_LINES_PER_CHUNK}. Independent of --n-workers.")
    parser.add_argument("--keep-intermediate-files", action="store_true",
                        help="Keep intermediate files, useful for debugging.")


def output_files(output_prefix: Path) -> dict:
    """The run's output paths from its prefix (<prefix>.parquet, _errors, _RELEASE, .log), checked not to exist."""
    def path(suffix):
        return check_safe_write(output_prefix.parent / f"{output_prefix.name}{suffix}")

    return {"output_file": path(".parquet"), "errors_file": path("_errors.parquet"),
            "release_file": path("_RELEASE.parquet"), "log_file": path(".log")}


def run(args, input_file: Path, output_prefix: Path) -> None:
    """Run the engine with add_args()'s options: check them, log the header, process, clean up."""
    if args.n_workers < 1:
        raise ValueError("--n-workers must be 1 or more")
    if args.chunk_size < 1:
        raise ValueError("--chunk-size must be 1 or more")
    if args.test:
        args.n_workers = 1
    files = output_files(output_prefix)
    log_utils.configure_logging(files["log_file"])
    # what made this output, at the top of the log: a hash of the code, the tables' sha256, the refs lock
    log_utils.log_header(input_file=input_file, output_prefix=output_prefix, chunk_size=args.chunk_size,
                         n_workers=args.n_workers, test=args.test)
    tmp_dir = Path(tempfile.mkdtemp())
    main(input_file, files["output_file"], files["errors_file"], tmp_dir, release_file=files["release_file"],
         is_test_run=args.test, n_workers=args.n_workers, chunk_size=args.chunk_size)
    if not args.keep_intermediate_files:
        shutil.rmtree(tmp_dir)

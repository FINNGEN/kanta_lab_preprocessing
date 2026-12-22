import logging
import shutil
import time
from collections.abc import Iterator
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from tqdm import tqdm

from kanta.log_utils import format_duration

logger = logging.getLogger(__name__)

N_LINES_PER_CHUNK = 200_000


def chunk_iterator(
    input_file: Path, *, is_test_run: bool = False, chunk_size: int = N_LINES_PER_CHUNK
) -> Iterator[tuple[int, pd.DataFrame]]:
    # Use pyarrow to read the Parquet file in chunks.
    parquet_file = pq.ParquetFile(input_file)

    chunk_index = 0
    for batch in parquet_file.iter_batches(batch_size=chunk_size):
        yield (
            chunk_index,
            batch.to_pandas(
                # Use nullable data-types backed by pyarrow.
                types_mapper=pd.ArrowDtype
            ),
        )

        chunk_index += 1

        # Yield only the first item when test run is ON
        if is_test_run:
            break


def write_chunk(dataframe: pd.DataFrame, chunks_dir: Path, chunk_index: int) -> Path:
    """Write one processed chunk to its own Parquet chunk file.

    Use `chunk_index` to keep track of order for later in-order concatenation.
    """
    chunk_path = chunks_dir / f"chunk_{chunk_index:06d}.parquet"
    dataframe.to_parquet(chunk_path, engine="pyarrow", compression="zstd", index=False)
    return chunk_path


def concatenate_chunks(
    chunks_dir: Path,
    output_file: Path,
    *,
    empty_schema: pa.Schema | None = None,
):
    """Concatenate chunks in filename order (zero-padded, so chunk order) into output_file, then delete chunks_dir.

    Pass `empty_schema` to still write an empty `output_file` when no chunks exist.
    """
    chunks = sorted(chunks_dir.glob("chunk_*.parquet"), key=lambda p: int(p.stem.split("_")[1]))  # by number

    start_time = time.perf_counter()
    writer = None
    try:
        for chunk_path in tqdm(chunks, desc=f"Concatenating into {output_file.name}"):
            table = pq.read_table(chunk_path)

            # Initialize the ParquetWriter, needs the schema. Match write_chunk's zstd so
            # concatenation doesn't decompress every chunk just to recompress it with a
            # different codec (pq.ParquetWriter's default is snappy).
            if writer is None:
                writer = pq.ParquetWriter(output_file, table.schema, compression="zstd")
            writer.write_table(table)

        if writer is None and empty_schema is not None:
            writer = pq.ParquetWriter(output_file, empty_schema, compression="zstd")

    finally:
        if writer is not None:
            writer.close()

    logger.info(
        f"Concatenated {len(chunks):,} chunks into {output_file.name} in "
        f"{format_duration(time.perf_counter() - start_time)}"
    )
    shutil.rmtree(chunks_dir)

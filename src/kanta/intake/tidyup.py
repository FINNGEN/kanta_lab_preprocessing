"""
Tidy-up the raw data into a subset of necessary column, and apply sorting
and deduplication.


Differences from the WDL implementation
=======================================
- No logging of duplicates/err lines.
- Outputs to a single parquet file, no .txt.gz, as this is very slow.


VM choice and performance
=========================
Best config: 32 CPUs / 32 GB RAM and use 24 buckets. Runs in 2-3 min.

For lower specs, run with 16 or 8 CPUs and allocate 2 GB RAM per CPU, use 24
buckets. Runs in 5-8 min.

Lowest tested working spec: 8 CPUs / 8 GB RAM, 32 buckets. Runs in 6-12 min.

If failing due to OOM in the sort+dedup stage, try increasing the bucket count.

The GCP VM type appears to matter. N2D is about 2x faster than E2.
"""

import shutil
import tempfile
from argparse import ArgumentParser
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq

from kanta.runs import check_safe_write


COLUMNS_UNIQUENESS_SORT = [
    "FINNGENID",
    "APPROX_EVENT_DAY",
    "TIME",
    "laboratoriotutkimusnimike",
    "paikallinentutkimusnimike_koodi",
    "tutkimusvastauksentila",
    "tutkimustulosarvo",
    "tutkimustulosyksikko",
    # Rows differing only in these were otherwise collapsed arbitrarily by sort order,
    # e.g. text-only results (value/unit NA) or conflicting outcome flags. See docs/intake_dedup.md.
    "tuloksenpoikkeavuus",
    "palvelutuottaja_organisaatio",
    "tutkimustulosteksti",
]


def main(
    assembled_file: Path,
    phenotype_file: Path,
    output_file: Path,
    tmp_dir: Path,
    *,
    partition_n_buckets: int,
    include_ids_file: Path | None = None,
):
    print()
    print("=== TIDY-UP STAGE ===")
    print("# Run info")
    print(f"- Partition into N buckets: {partition_n_buckets}")
    print(f"- Directory for intermediate files: {tmp_dir}")
    print(f"- Output file: {output_file}")
    print(f"- Include-IDs file: {include_ids_file}")

    tmp_file_consolidate = tmp_dir / "consolidated.parquet"

    tmp_dir_partition = tmp_dir / "partition"
    tmp_dir_partition.mkdir()

    tmp_dir_sort_dedup = tmp_dir / "sort_dedup"
    tmp_dir_sort_dedup.mkdir()

    tmp_dir_duplicates = tmp_dir / "duplicates"
    tmp_dir_duplicates.mkdir()

    print("# Consolidate")
    consolidated_file = consolidate_columns(assembled_file, tmp_file_consolidate)

    if include_ids_file is not None:
        print("# Filter to included FINNGENIDs")
        tmp_file_filtered = tmp_dir / "filtered.parquet"
        consolidated_file = filter_include_ids(
            consolidated_file,
            include_ids_file,
            tmp_file_filtered,
            summary_file=output_file.with_name(f"{output_file.stem}_include_filter.tsv"),
        )

    print("# Partition")
    partition(consolidated_file, tmp_dir_partition, partition_n_buckets)

    print("# Sort + Dedup")
    for bucket_file in tmp_dir_partition.glob("bucket_id__*.parquet"):
        kept, dropped = sort_dedup(pl.scan_parquet(bucket_file))
        kept.sink_parquet(tmp_dir_sort_dedup / bucket_file.name)
        dropped.sink_parquet(tmp_dir_duplicates / bucket_file.name)

    duplicates_output_file = output_file.with_name(f"{output_file.stem}_duplicates.parquet")
    print(f"# Writing duplicate rows to {duplicates_output_file}")
    duplicate_bucket_files = sorted(tmp_dir_duplicates.glob("bucket_id__*.parquet"))
    concatenate_parquet_files(duplicate_bucket_files, duplicates_output_file)

    print("# Concatenate + join SEX")
    bucket_files = []
    for bucket_id in range(partition_n_buckets):
        bucket_files.append(tmp_dir_sort_dedup / f"bucket_id__{bucket_id}.parquet")

    df_pheno = pl.scan_csv(
        phenotype_file,
        infer_schema=False,
        separator="\t",
    ).select("FINNGENID", "SEX")

    df_concat = (
        pl.scan_parquet(bucket_files)
        # Join SEX
        .join(
            df_pheno,
            left_on="FINNGENID",
            right_on="FINNGENID",
            how="left",
            maintain_order="left",
        )
        .with_row_index(name="_rowid", offset=1)
    )

    print("# Sanitize text fields")
    # Unicode "SYMBOL FOR NEWLINE", displayed as: ␤
    unicode_newline = "\u2424"
    # Unicode "SYMBOL FOR HORIZONTAL TABULATION", displayed as: ␉
    unicode_tab = "\u2409"
    trusted_columns = [
        "FINNGENID",
        "EVENT_AGE",
        "APPROX_EVENT_DAY",
        "TIME",
        "asiakirjaoid",
        "merkintaoid",
        "entryoid",
        "load_id",
        "file_name",
        "laboratoriotutkimusoid",
        "_rowid",
        "_rowid_source",
        "SEX",
    ]
    (
        df_concat.with_columns(
            pl.selectors.exclude(*trusted_columns)
            .str.replace_all(pattern="\r\n|\r|\n", value=unicode_newline)
            .str.replace_all(pattern="\t", value=unicode_tab, literal=True)
        )
        # Re-order column to be somewhat backward compatible with previous implementation
        .select(
            "_rowid",
            "_rowid_source",
            "FINNGENID",
            "EVENT_AGE",
            "APPROX_EVENT_DAY",
            "TIME",
            "laboratoriotutkimusnimike",
            "paikallinentutkimusnimike_koodi",
            "paikallinentutkimusnimike_selite",
            "tutkimuskoodistonjarjestelma",
            "tutkimusvastauksentila",
            "tutkimustulosarvo",
            "tutkimustulosyksikko",
            "tutkimuksentekotapa",
            "tuloksenpoikkeavuus",
            "viitearvoryhma",
            "viitevalialkuarvo",
            "viitevalialkuyksikko",
            "viitevaliloppuarvo",
            "viitevaliloppuyksikko",
            "viitevaliteksti",
            "tutkimustulosteksti",
            "palvelutuottaja_organisaatio",
            "SEX",
        )
        .sink_parquet(output_file)
    )


def init_cli():
    parser = ArgumentParser()
    parser.add_argument(
        "--assembled-file",
        help="Path to assembled file from the intake.assemble step (Parquet)",
        required=True,
        type=Path,
    )
    parser.add_argument(
        "--phenotype-file",
        help="Path to phenotype file with FINNGENID and SEX columns (.txt.gz)",
        required=True,
        type=Path,
    )
    parser.add_argument(
        "--output-file",
        help="Path to write the output file (default: the assembled file's name without _assembled, in the current "
        "folder, e.g. x_assembled.parquet -> x.parquet)",
        type=Path,
        default=None,
    )
    parser.add_argument(
        "--partition-n-buckets",
        help="How many buckets to partition the data into to spread the sort+dedup computations.",
        required=False,
        type=int,
        default=24,
    )
    parser.add_argument(
        "--include-ids-file",
        help="Only keep rows whose FINNGENID is in this file (one ID per line, optional FINNGENID header).",
        required=False,
        type=Path,
        default=None,
    )
    parser.add_argument(
        "--keep-intermediate-files",
        help="Keep intermediate files, useful for debugging.",
        action="store_true",
    )
    args = parser.parse_args()
    args.output_file = args.output_file or default_output_file(args.assembled_file)

    return args


def default_output_file(assembled_file: Path) -> Path:
    """The assembled file's name without _assembled, in the current folder."""
    return Path(f"{assembled_file.stem.removesuffix('_assembled')}.parquet")


def consolidate_columns(assembled_file: Path, output_file: Path) -> Path:
    """Remove unnecessary columns form the assembled file and rename the ones we will keep."""
    rename_columns = {
        "main.FINNGENID": "FINNGENID",
        "main.EVENT_AGE": "EVENT_AGE",
        "main.APPROX_EVENT_DAY": "APPROX_EVENT_DAY",
        "main.TIME": "TIME",
        "main.laboratoriotutkimusnimike": "laboratoriotutkimusnimike",
        "main.paikallinentutkimusnimike_koodi": "paikallinentutkimusnimike_koodi",
        "main.paikallinentutkimusnimike_selite": "paikallinentutkimusnimike_selite",
        "main.tutkimuskoodistonjarjestelma": "tutkimuskoodistonjarjestelma",
        "main.tutkimusvastauksentila": "tutkimusvastauksentila",
        "main.tutkimustulosarvo": "tutkimustulosarvo",
        "main.tutkimustulosyksikko": "tutkimustulosyksikko",
        "main.tutkimuksentekotapa": "tutkimuksentekotapa",
        "main.tuloksenpoikkeavuus": "tuloksenpoikkeavuus",
        "main.viitearvoryhma": "viitearvoryhma",
        "main.viitevalialkuarvo": "viitevalialkuarvo",
        "main.viitevalialkuyksikko": "viitevalialkuyksikko",
        "main.viitevaliloppuarvo": "viitevaliloppuarvo",
        "main.viitevaliloppuyksikko": "viitevaliloppuyksikko",
        "main.palvelutuottaja_organisaatio": "palvelutuottaja_organisaatio",
        "freetext.tutkimustulosteksti": "tutkimustulosteksti",
        "freetext.viitevaliteksti": "viitevaliteksti",
    }

    out_columns = list(rename_columns.keys()) + ["_rowid_source"]

    (
        pl.scan_parquet(assembled_file)
        .select(pl.col(out_columns))
        .rename(rename_columns)
        .sink_parquet(output_file)
    )

    return output_file


def read_include_ids(include_ids_file: Path) -> pl.LazyFrame:
    """Read a one-ID-per-line file into a unique FINNGENID frame. A FINNGENID header line is allowed."""
    return (
        pl.scan_csv(
            include_ids_file,
            has_header=False,
            new_columns=["FINNGENID"],
            infer_schema=False,
            separator="\t",
        )
        .select(pl.col("FINNGENID").str.strip_chars())
        .filter(pl.col("FINNGENID").is_not_null() & (pl.col("FINNGENID") != "") & (pl.col("FINNGENID") != "FINNGENID"))
        .unique()
    )


def filter_include_ids(
    consolidated_file: Path, include_ids_file: Path, output_file: Path, *, summary_file: Path
) -> Path:
    """Keep only rows whose FINNGENID is in the include list, and report what was excluded."""
    df_ids = read_include_ids(include_ids_file)

    (
        pl.scan_parquet(consolidated_file)
        .join(df_ids, on="FINNGENID", how="semi")
        .sink_parquet(output_file)
    )

    n_list_ids = df_ids.select(pl.len()).collect().item()
    if n_list_ids == 0:
        raise ValueError(f"No FINNGENIDs found in include-IDs file: {include_ids_file}")

    rows_before, ids_before = (
        pl.scan_parquet(consolidated_file)
        .select(pl.len(), pl.col("FINNGENID").n_unique())
        .collect(engine="streaming")
        .row(0)
    )
    rows_after, ids_after = (
        pl.scan_parquet(output_file)
        .select(pl.len(), pl.col("FINNGENID").n_unique())
        .collect(engine="streaming")
        .row(0)
    )

    summary = {
        "rows_before": rows_before,
        "rows_after": rows_after,
        "rows_excluded": rows_before - rows_after,
        "ids_before": ids_before,
        "ids_after": ids_after,
        "ids_excluded": ids_before - ids_after,
        "ids_in_list": n_list_ids,
        "ids_in_list_not_in_data": n_list_ids - ids_after,
    }
    for key, value in summary.items():
        print(f"- {key}: {value:,}")
    if rows_after == 0:
        print("!!! No rows left after include-IDs filter !!!")

    pl.DataFrame({"metric": list(summary), "value": list(summary.values())}).write_csv(
        summary_file, separator="\t"
    )
    print(f"Wrote include-filter summary to {summary_file}")

    return output_file


def partition(assembled_file: Path, tmp_dir: Path, n_buckets):
    for bucket_id in range(n_buckets):
        (
            pl.scan_parquet(assembled_file)
            .filter(pl.col("FINNGENID").hash() % n_buckets == bucket_id)
            .sink_parquet(tmp_dir / f"bucket_id__{bucket_id}.parquet")
        )


def concatenate_parquet_files(input_files: list[Path], output_file: Path) -> None:
    """Concatenate parquet files by copying row batches directly, one at a time.

    Polars' `sink_parquet` over a multi-file `scan_parquet` is not reliably
    streaming in all versions/engines, and has been observed to materialize
    the whole dataset in memory. Using pyarrow directly guarantees a bounded
    memory footprint regardless of total row count.
    """
    writer = None
    try:
        for input_file in input_files:
            reader = pq.ParquetFile(input_file)
            if writer is None:
                writer = pq.ParquetWriter(output_file, reader.schema_arrow, compression="zstd")
            for batch in reader.iter_batches():
                writer.write_batch(batch)
    finally:
        if writer is not None:
            writer.close()


def sort_dedup(frame: pl.LazyFrame | pl.DataFrame):
    """Sort by the full column order, then split into kept rows (first per duplicate key) and dropped duplicates."""
    all_columns = frame.collect_schema().names()
    sort_subset_columns = set(COLUMNS_UNIQUENESS_SORT)
    other_columns = []
    for cc in all_columns:
        if cc not in sort_subset_columns:
            other_columns.append(cc)

    sort_full_columns = COLUMNS_UNIQUENESS_SORT + other_columns

    sorted_frame = frame.sort(by=sort_full_columns)
    is_first = pl.struct(COLUMNS_UNIQUENESS_SORT).is_first_distinct()

    kept = sorted_frame.filter(is_first)
    dropped = sorted_frame.filter(~is_first)
    return kept, dropped


if __name__ == "__main__":
    args = init_cli()

    check_safe_write(args.output_file)
    check_safe_write(args.output_file.with_name(f"{args.output_file.stem}_duplicates.parquet"))
    tmp_dir = Path(tempfile.mkdtemp())

    main(
        args.assembled_file,
        args.phenotype_file,
        args.output_file,
        tmp_dir,
        partition_n_buckets=args.partition_n_buckets,
        include_ids_file=args.include_ids_file,
    )

    if not args.keep_intermediate_files:
        shutil.rmtree(tmp_dir)

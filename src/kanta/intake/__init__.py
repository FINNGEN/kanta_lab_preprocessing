"""The intake: assemble (merge each main + free-text file pair, stack the pairs), then tidyup (deduplicate, add SEX
and ROWID). add_args() and run() serve both its CLI (python -m kanta.intake) and the whole pipeline's (python -m kanta)."""
import shutil
from pathlib import Path


def add_args(parser) -> None:
    parser.add_argument("--source-list-file", required=True, type=Path,
                        help="File containing pair of paths to main & freetext data, one pair per line (TSV without "
                             "header).")
    parser.add_argument("--phenotype-file", required=True, type=Path,
                        help="Path to phenotype file with FINNGENID and SEX columns (.txt.gz)")
    parser.add_argument("--output-dir", required=True, type=Path, help="Path to write the output files")
    parser.add_argument("--partition-n-buckets", type=int, default=24,
                        help="How many buckets to partition the data into to spread the sort+dedup computations.")
    parser.add_argument("--include-ids-file", type=Path, default=None,
                        help="Only keep rows whose FINNGENID is in this file (one ID per line, optional FINNGENID "
                             "header).")


def run(args, assembled_file: Path, tidied_file: Path, keep_intermediate_files: bool = False) -> None:
    """Assemble, then tidy up, into these files (checked not to exist first)."""
    from kanta import output
    from kanta.intake import assemble, tidyup

    output.check_safe_write(assembled_file)
    output.check_safe_write(tidied_file)
    output.check_safe_write(tidied_file.with_name(f"{tidied_file.stem}_duplicates.parquet"))
    tmp_dir = output.create_tmp_dir()
    assemble.main(args.source_list_file, assembled_file)
    tidyup.main(assembled_file, args.phenotype_file, tidied_file, tmp_dir=tmp_dir,
                partition_n_buckets=args.partition_n_buckets, include_ids_file=args.include_ids_file)
    if not keep_intermediate_files:
        shutil.rmtree(tmp_dir)

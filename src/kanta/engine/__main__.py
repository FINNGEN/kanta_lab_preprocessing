from argparse import ArgumentParser
from datetime import date
from pathlib import Path

from kanta import engine

if __name__ == "__main__":
    parser = ArgumentParser(description="Kanta Lab preprocessing pipeline: post-intake data ⇒ clean data.")
    parser.add_argument("--input-file", type=Path, required=True,
                        help="Path to the Kanta Lab data file coming from the intake stage (Parquet)")
    parser.add_argument("--output-prefix", type=Path, default=f"kanta_dev_{date.today():%Y_%m_%d}",
                        help="Prefix for the output files: <prefix>.parquet (the cleaned data), <prefix>_errors.parquet "
                             "(rows dropped/flagged by filters), <prefix>_RELEASE.parquet (the curated release file), "
                             "<prefix>_unit_lookup.tsv (the unit spellings) and <prefix>.log. Defaults to "
                             "kanta_dev_<YYYY_MM_DD> (today's date) in the current directory.")
    engine.add_args(parser)
    args = parser.parse_args()
    engine.run(args, args.input_file, args.output_prefix)

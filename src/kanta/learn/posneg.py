#!/usr/bin/env python3
"""Tally of the free texts the pos/neg table (pos_text_mapping.tsv) can map, from an engine output parquet.

Reads the engine's main output parquet (not _RELEASE, which has no MEASUREMENT_FREE_TEXT) and writes
pos_text_tally.tsv (in --out, default the current directory), keyed like the table:
  OMOP_ID "*"         texts containing pos/neg (case-insensitive), counted over all tests
  OMOP_ID <concept>   texts containing "+", per test with a concept (OMOP_ID not NA/0/-1), DESC = concept name
with COUNT (rows) and Npeople (distinct FINNGENIDs); only keys with Npeople >= privacy.MIN_N. A text with a tab or
newline can't be a table key (the table is tab-separated, unquoted): those are left out and counted in the log.

No comparison with the table here: the /update-posneg skill reads the tally against the committed table (new keys =
tally keys not in the table), asks about them, and refreshes the table's counts.

  python -m kanta.learn.posneg [<engine_output>.parquet] [--out DIR] [--test [N]]
"""
import argparse
import sys
from pathlib import Path

import polars as pl

from kanta import config, privacy
from kanta.engine import reference_data
from kanta.runs import latest_engine_output

DEFAULT_TEST_LINES = 1_000_000
OUT_NAME = "pos_text_tally.tsv"

OMOP, TEXT = "harmonization_omop::OMOP_ID", "MEASUREMENT_FREE_TEXT"
COLUMNS = [OMOP, TEXT, "DESC", "COUNT", "Npeople"]
# matched case-insensitively against the parquet's columns
INPUT_COLUMNS = {"id": "FINNGENID", "text": TEXT.upper(), "omop": OMOP.upper()}
NO_CONCEPT = ["NA", "0", "-1"]  # the engine writes NA (unmapped) or 0 (matched, not approved); -1 in older outputs


def scan_input(input_file, test_lines=None) -> pl.LazyFrame:
    """The 3 needed columns as strings (null -> "NA"), rows without a person or a text dropped."""
    names = pl.scan_parquet(input_file).collect_schema().names()
    cols = {}
    for key, wanted in INPUT_COLUMNS.items():
        match = next((c for c in names if c.upper() == wanted), None)
        if match is None:
            sys.exit(f"Error: column {wanted} not found in {input_file}")
        cols[key] = match
    lf = pl.scan_parquet(input_file)
    if test_lines:
        lf = lf.head(test_lines)
    lf = lf.select(pl.col(c).cast(pl.String).fill_null("NA").alias(k) for k, c in cols.items())
    return lf.filter((pl.col("id") != "NA") & (pl.col("text") != "NA"))


def count(lf: pl.LazyFrame, row_filter, by: list[str]) -> pl.DataFrame:
    return (
        lf.filter(row_filter)
        .group_by(by)
        .agg(COUNT=pl.len(), Npeople=pl.col("id").n_unique())
        .filter(pl.col("Npeople") >= privacy.MIN_N)
        .collect(engine="streaming")
    )


def tally(input_file, test_lines=None) -> pl.DataFrame:
    lf = scan_input(input_file, test_lines)
    any_test = count(lf, pl.col("text").str.contains("(?i)pos|neg"), ["text"]).with_columns(
        omop=pl.lit(config.POS_TEXT_ANY_TEST), DESC=pl.lit(config.POS_TEXT_ANY_TEST))
    names = reference_data.concept_names()
    on_test = count(lf, pl.col("text").str.contains("+", literal=True) & ~pl.col("omop").is_in(NO_CONCEPT),
                    ["omop", "text"])
    on_test = on_test.with_columns(DESC=pl.col("omop").replace_strict(names, default="NOT_IN_MAP"))
    out = pl.concat([any_test.select(on_test.columns), on_test]).rename({"omop": OMOP, "text": TEXT})
    return out.select(COLUMNS).sort(["COUNT", OMOP, TEXT], descending=[True, False, False])


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0], epilog=__doc__.split("\n", 2)[2],
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("input", nargs="?", default=latest_engine_output(),
                   help="engine main output parquet (default: the latest run's, now %(default)s)")
    p.add_argument("--out", default=".", help="output folder (default: the current directory)")
    p.add_argument("--test", nargs="?", const=DEFAULT_TEST_LINES, type=int,
                   help=f"only the first N rows (default N {DEFAULT_TEST_LINES:,})")
    args = p.parse_args(argv)
    if args.input is None:
        sys.exit("no engine run found: pass the engine main output parquet")

    print(f"Reading {args.input}" + (f" (first {args.test:,} rows)" if args.test else ""))
    df = tally(args.input, args.test)
    bad = df[TEXT].str.contains(r"[\t\r\n]")
    if bad.any():
        print(f"  {int(bad.sum())} key(s) left out: the text has a tab or newline")
        df = df.filter(~bad)
    any_test = df[OMOP] == config.POS_TEXT_ANY_TEST
    print(f"  {int(any_test.sum())} pos/neg texts (any test), {int((~any_test).sum())} '+' texts on "
          f"{df.filter(~any_test)[OMOP].n_unique()} tests, each >= {privacy.MIN_N} people")
    out = Path(args.out) / OUT_NAME
    out.parent.mkdir(parents=True, exist_ok=True)
    df.write_csv(out, separator="\t", quote_style="never", line_terminator="\n")
    print(f"wrote {out} ({len(df)} rows)")


if __name__ == "__main__":
    main()

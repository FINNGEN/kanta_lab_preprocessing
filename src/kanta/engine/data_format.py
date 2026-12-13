"""Re-sort src/kanta/engine/data/omop_qc.tsv: rows with a real THRESHOLD first (ordered by
OMOP_ID, then THRESHOLD, both numeric), then every placeholder row (THRESHOLD="NA") as one
block at the bottom (ordered by OMOP_ID). Run this after hand-editing the file, before
committing -- tests/test_omop_qc_sorted.py enforces the same ordering in CI, so an out-of-order
commit fails review rather than just looking untidy.

Sorting is purely for human legibility: reference_data.get_compiled_omop_qc() re-derives its own
ordering at load time and doesn't depend on the file's row order for correctness.

Usage
-----
  python -m kanta.engine.data_format
"""

import pandas as pd

from kanta import config

_QC_FILE = config.OMOP_QC_FILE


def omop_qc_order(df: pd.DataFrame) -> pd.Index:
    """The row order omop_qc.tsv must have: real thresholds first (OMOP_ID, then THRESHOLD, numeric), then the
    placeholder rows (THRESHOLD "NA") by OMOP_ID. Used by main() and by tests/test_omop_qc_sorted.py."""
    threshold = pd.to_numeric(df["THRESHOLD"], errors="coerce")
    key = pd.DataFrame({
        "is_placeholder": threshold.isna(),
        "omop_id": pd.to_numeric(df["harmonization_omop::OMOP_ID"], errors="coerce"),
        "threshold": threshold,
    })
    return key.sort_values(["is_placeholder", "omop_id", "threshold"], kind="stable").index


def main(argv=None):
    import argparse
    ap = argparse.ArgumentParser(prog="python -m kanta.engine.data_format",
                                 description=f"Re-sort {_QC_FILE.name} in place: rows with a threshold first, then the NA "
                                             "placeholders. Run it after hand-editing the file; CI checks the order.")
    ap.add_argument("--check", action="store_true", help="only report whether it is sorted (exit 1 if not)")
    args = ap.parse_args(argv)
    # keep_default_na=False so the file's own literal "NA" text round-trips unchanged --
    # otherwise pandas reads "NA" as a real NaN and writes it back out as an empty string.
    df = pd.read_csv(_QC_FILE, sep="\t", dtype=str, keep_default_na=False)

    order = omop_qc_order(df)

    if (order == df.index).all():
        print(f"{_QC_FILE} is already sorted -- nothing to do.")
        return 0
    if args.check:
        print(f"{_QC_FILE} is not sorted: run python -m kanta.engine.data_format")
        return 1

    df.loc[order].to_csv(_QC_FILE, sep="\t", index=False)
    print(f"Re-sorted {_QC_FILE} ({len(df)} rows).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

import pandas as pd

from kanta import config
from kanta.engine.filters import ErrorSink, filter_minimal, fix_unit, harmonization, outcome, qc, ref_range


def rename_cols(df: pd.DataFrame) -> pd.DataFrame:
    return df.rename(columns=config.COLUMN_ALIASES)


def snapshot_source_cols(df: pd.DataFrame) -> pd.DataFrame:
    """Preserve the raw pre-cleaning value of config.SOURCE_COLUMNS as source::<col>."""
    for col in config.SOURCE_COLUMNS:
        df[f"source::{col}"] = df[col]
    return df


def select_out_cols(df: pd.DataFrame) -> pd.DataFrame:
    return df[list(config.OUTPUT_COLUMNS)]


def run_all(df: pd.DataFrame, errors: ErrorSink) -> pd.DataFrame:
    return (
        df.pipe(rename_cols)
        .pipe(snapshot_source_cols)
        .pipe(filter_minimal.run, errors)
        # right after the test name and reference texts are final, so unit fixes and outcomes can use the ranges
        .pipe(ref_range.run)
        .pipe(fix_unit.run)
        .pipe(harmonization.run)
        .pipe(outcome.run)
        .pipe(qc.run, errors)
        .pipe(select_out_cols)
    )


def build_release(df: pd.DataFrame) -> pd.DataFrame:
    """Select/rename/type the engine-output columns kept for the release file.

    Reads config.OUTPUT_COLUMNS: keep=False columns are dropped. Everything else is
    renamed and cast to its release dtype, replacing the literal "NA" sentinel with a
    real null first -- except the columns in config.RELEASE_KEEP_NA.
    """
    out = {}
    for src_col, (keep, name, dtype) in config.OUTPUT_COLUMNS.items():
        if not keep:
            continue

        series = df[src_col]

        if dtype == "datetime64[ns, UTC]":
            out[name] = pd.to_datetime(series, format=config.DATE_TIME_FORMAT, utc=True)
            continue

        if src_col not in config.RELEASE_KEEP_NA:
            series = series.replace("NA", pd.NA)
        if dtype == "boolean":
            series = series.map({"1": True, "0": False})
        out[name] = series.astype(dtype)

    return pd.DataFrame(out, index=df.index)

import pandas as pd

from kanta import config
from kanta.engine.errors import ErrorSink
from kanta.engine.filters import filter_minimal, fix_unit, harmonization, outcome, qc, ref_range


def rename_cols(df: pd.DataFrame) -> pd.DataFrame:
    return df.rename(columns=config.COLUMN_ALIASES)


def snapshot_source_cols(df: pd.DataFrame) -> pd.DataFrame:
    """Preserve the raw pre-cleaning value of config.SOURCE_COLUMNS as source::<col>."""
    for col in config.SOURCE_COLUMNS:
        df[f"source::{col}"] = df[col]
    return df


def select_out_cols(df: pd.DataFrame) -> pd.DataFrame:
    return df[list(config.OUTPUT_COLUMNS)]


def run_all(
    df: pd.DataFrame,
    errors: ErrorSink,
    verbose: bool = False,
) -> pd.DataFrame:
    return (
        df.pipe(rename_cols)
        .pipe(snapshot_source_cols)
        .pipe(filter_minimal.run, errors, verbose)
        # right after the test name and reference texts are final, so unit fixes and outcomes can use the ranges
        .pipe(ref_range.run, verbose)
        .pipe(fix_unit.run, verbose)
        .pipe(harmonization.run, verbose)
        .pipe(outcome.run, verbose)
        .pipe(qc.run, errors, verbose)
        .pipe(select_out_cols)
    )


def _release_spec(column_spec: tuple) -> tuple[bool, str, str, bool]:
    """Normalize a config.OUTPUT_COLUMNS value to (keep, name, dtype, nullify)."""
    keep, name, dtype, *rest = column_spec
    nullify = rest[0] if rest else True
    return keep, name, dtype, nullify


def build_release(df: pd.DataFrame) -> pd.DataFrame:
    """Select/rename/type the engine-output columns kept for the release file.

    Reads config.OUTPUT_COLUMNS: keep=False columns are dropped. Everything else is
    renamed and cast to its release dtype, replacing the literal "NA" sentinel with a
    real null first -- unless nullify=False for that column, where an unmapped/unknown
    value is itself informative (e.g. TEST_NAME) rather than missing data.
    """
    out = {}
    for src_col, spec in config.OUTPUT_COLUMNS.items():
        keep, name, dtype, nullify = _release_spec(spec)
        if not keep:
            continue

        series = df[src_col]

        if dtype == "datetime64[ns, UTC]":
            out[name] = pd.to_datetime(series, format=config.DATE_TIME_FORMAT, utc=True)
            continue

        if nullify:
            series = series.replace("NA", pd.NA)
        if dtype == "boolean":
            series = series.map({"1": True, "0": False})
        out[name] = series.astype(dtype)

    return pd.DataFrame(out, index=df.index)

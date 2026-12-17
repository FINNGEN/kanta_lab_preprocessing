"""Helpers the filters share."""
import pandas as pd

from kanta import config


def to_float(s: pd.Series) -> pd.Series:
    """The values as plain float64, NaN where not a number. The cast matters: an Arrow-backed (string[pyarrow]) column
    coerces a non-numeric token like "NA" to a NaN *value* that pyarrow's validity bitmap still marks "not null", so
    .notna() on the raw pd.to_numeric() result would be True; plain float64 has IEEE NaN semantics."""
    return pd.to_numeric(s, errors="coerce").astype("float64")


def clean_free_text(text: pd.Series) -> pd.Series:
    """Lower-cased free text with the result prefixes (config.FREE_TEXT_RESULT_STRINGS, e.g. "tulos:") stripped and
    config.FREE_TEXT_MEASUREMENT_REPLACEMENTS applied (the caller lower-cases it, as it treats nulls its own way)."""
    for pattern in config.FREE_TEXT_RESULT_STRINGS:
        text = text.str.replace(rf"^\s*{pattern}\s*", "", regex=True)
    for pattern, replacement in config.FREE_TEXT_MEASUREMENT_REPLACEMENTS:
        text = text.str.replace(pattern, replacement, regex=True)
    return text

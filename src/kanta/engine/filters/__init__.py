"""Helpers the filters share: the error sink, QC notes, free-text and number parsing."""
from dataclasses import dataclass, field

import numpy as np
import pandas as pd
import pyarrow as pa

from kanta import config

# The subset of ERR_COLUMNS that identify the source row, i.e. everything
# except the ERR/ERR_VALUE pair that each filter fills in.
ID_COLUMNS = [col for col in config.ERR_COLUMNS if col not in ("ERR", "ERR_VALUE")]

# Schema used to write an empty errors file when no chunk flagged any rows, so the errors
# output file can always be relied on to exist.
EMPTY_SCHEMA = pa.schema(
    [(col, pa.int64()) for col in ID_COLUMNS] + [("ERR", pa.string()), ("ERR_VALUE", pa.string())]
)


@dataclass
class ErrorSink:
    """Accumulates rows dropped/flagged by filters, normalized to config.ERR_COLUMNS."""

    frames: list[pd.DataFrame] = field(default_factory=list)

    def add(self, df: pd.DataFrame, *, err_name: str, err_value) -> None:
        if df.empty:
            return

        frame = df[ID_COLUMNS].copy()
        frame["ERR"] = err_name
        frame["ERR_VALUE"] = err_value
        # Different filters build err_value from columns of different Arrow string widths;
        # forcing object dtype keeps every chunk's schema consistent for concatenation.
        frame = frame.astype({"ERR": object, "ERR_VALUE": object})
        self.frames.append(frame[config.ERR_COLUMNS])


def add_qc_note(df: pd.DataFrame, idx: pd.Index, notes: pd.Series) -> None:
    """Append notes to QC_NOTES at idx (created as "NA" by harmonization.run).

    Concatenates with ";" when a row already has a note there, so filters running at different
    stages can each layer their own note onto the same row without clobbering earlier ones.
    """
    if idx.empty:
        return

    existing = df.loc[idx, "QC_NOTES"]
    is_first_note = existing == "NA"
    df.loc[idx, "QC_NOTES"] = np.where(is_first_note, notes, existing + ";" + notes)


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

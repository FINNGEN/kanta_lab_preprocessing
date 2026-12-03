from dataclasses import dataclass, field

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

import operator

import pandas as pd

from kanta import config
from kanta.engine import reference_data
from kanta.engine.filters import ErrorSink, add_qc_note

_OPS = {
    "<": operator.lt,
    "<=": operator.le,
    ">": operator.gt,
    ">=": operator.ge,
    "==": operator.eq,
    "!=": operator.ne,
}


def check_dates_in_measurement(df: pd.DataFrame, errors: ErrorSink) -> pd.DataFrame:
    """Drop rows whose MEASUREMENT_VALUE looks like a DDMMYY date typed into a value field
    (exactly 6 digits, day/month/year each in a plausible range).
    """
    col = "MEASUREMENT_VALUE"

    cleaned = df[col].str.replace(r"\.0$", "", regex=True).str.strip()
    parts = cleaned.str.extract(r"^(?P<day>\d{2})(?P<month>\d{2})(?P<year>\d{2})$")
    day = pd.to_numeric(parts["day"], errors="coerce")
    month = pd.to_numeric(parts["month"], errors="coerce")
    year = pd.to_numeric(parts["year"], errors="coerce")

    is_date = (
        (day >= 1) & (day <= 31) & (month >= 1) & (month <= 12) & (year >= 0) & (year <= 99)
    ).fillna(False)

    bad_rows = df.loc[is_date]
    errors.add(
        bad_rows,
        err_name="DATE_IN_MEASUREMENT",
        err_value=(
            bad_rows["TEST_NAME_ABBREVIATION"].str.cat(bad_rows["harmonization_omop::MEASUREMENT_VALUE"], sep="::")
            .str.cat(bad_rows["MEASUREMENT_FREE_TEXT"], sep="::")
            .str.cat(bad_rows[col], sep="::")
        ),
    )
    return df.loc[~is_date]


def flag_omop_qc(df: pd.DataFrame) -> pd.DataFrame:
    """Flag QC_PASS="0" for rows failing a per-OMOP_ID threshold rule (get_omop_qc()).

    OMOP_ID  THRESHOLD  SIDE  ->  QC_PASS
    3000963  500        >     ->  "0" if value > 500
    3026361  20         >     ->  "0" if value > 20
    3026361  0.5        <     ->  "0" if value < 0.5

    A concept can have several limits per side; QC_NOTES gets the note of the outermost one the value fails.

    Interval (</<=/>/>=) rules are applied via a single grouped merge_asof against a compiled
    per-OMOP_ID step function (see reference_data.get_compiled_omop_qc); ==/!= point rules are
    applied separately and OR'd on top, since they aren't representable as an interval.
    """
    breakpoints, point_rules, registered_ids = reference_data.get_compiled_omop_qc()
    is_registered = df["harmonization_omop::OMOP_ID"].isin(registered_ids)
    df.loc[is_registered, "QC_PASS"] = "1"

    value = pd.to_numeric(df["harmonization_omop::MEASUREMENT_VALUE"], errors="coerce")

    has_interval = (
        df["harmonization_omop::OMOP_ID"].isin(breakpoints["harmonization_omop::OMOP_ID"])
        & value.notna()
    )
    if has_interval.any():
        probe = pd.DataFrame({
            "_orig_idx": df.index[has_interval],
            "harmonization_omop::OMOP_ID": df.loc[has_interval, "harmonization_omop::OMOP_ID"].to_numpy(),
            "value": value.loc[has_interval].to_numpy(),
        }).sort_values("value")

        merged = pd.merge_asof(
            probe, breakpoints.sort_values("threshold"),
            left_on="value", right_on="threshold",
            by="harmonization_omop::OMOP_ID",
            direction="backward",
        )
        fail = merged.loc[merged["note"].notna()]
        if len(fail):
            fail_idx = pd.Index(fail["_orig_idx"])
            df.loc[fail_idx, "QC_PASS"] = "0"
            add_qc_note(df, fail_idx, pd.Series(fail["note"].to_numpy(), index=fail_idx))

    for _, rule in point_rules.iterrows():
        omop_mask = df["harmonization_omop::OMOP_ID"] == rule["harmonization_omop::OMOP_ID"]
        fail_mask = omop_mask & _OPS[rule["SIDE"]](value, rule["THRESHOLD"])
        if not fail_mask.any():
            continue
        fail_idx = df.index[fail_mask]
        df.loc[fail_idx, "QC_PASS"] = "0"
        add_qc_note(df, fail_idx, pd.Series(rule["QC_NOTES"], index=fail_idx))
    return df


def flag_outcome_mismatch(df: pd.DataFrame) -> pd.DataFrame:
    """Flag QC_PASS="0" + QC_NOTES += "OUTCOME_EXTRACT_CONFLICT" where (TEST_OUTCOME,
    extracted::IS_POS) lands on a config.OUTCOME_MISMATCH pair (e.g. a categorical "Normal"
    outcome alongside a text-extracted positive result).
    """
    keys = pd.MultiIndex.from_frame(df[["TEST_OUTCOME", "extracted::IS_POS"]])
    fail_mask = keys.isin(config.OUTCOME_MISMATCH)

    if fail_mask.any():
        fail_idx = df.index[fail_mask]
        df.loc[fail_idx, "QC_PASS"] = "0"
        add_qc_note(df, fail_idx, pd.Series("OUTCOME_EXTRACT_CONFLICT", index=fail_idx))
    return df


def run(df: pd.DataFrame, errors: ErrorSink) -> pd.DataFrame:
    df["QC_PASS"] = "2"  # unchecked; flag_omop_qc sets "1" (registered) and "0" (failed)
    return (
        df.pipe(check_dates_in_measurement, errors)
        .pipe(flag_omop_qc)
        .pipe(flag_outcome_mismatch)
    )

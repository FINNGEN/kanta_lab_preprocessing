import re

import numpy as np
import pandas as pd

from kanta import config
from kanta.engine import reference_data
from kanta.engine.filters.fix_unit import normalize_unit_candidate


def check_unit_convertible(df: pd.DataFrame, verbose: bool = False) -> pd.DataFrame:
    """Populate harmonization_omop::IS_UNIT_VALID: whether MEASUREMENT_UNIT is a unit the harmonisation table can
    convert (reference_data.get_convertible_units())."""
    is_valid = df["MEASUREMENT_UNIT"].isin(reference_data.get_convertible_units())
    df["harmonization_omop::IS_UNIT_VALID"] = np.where(is_valid, "1", "0")
    if verbose:
        counts = df["harmonization_omop::IS_UNIT_VALID"].value_counts().to_dict()
        print(f"[harmonization] IS_UNIT_VALID counts: {counts}")

    return df


_VALUE_TRAILING_RE = re.compile(r"^(-?\d+(?:\.\d+)?)\s*(.*)$")
_TIME_POINT_RE = re.compile(config.FREE_TEXT_TIME_POINT_RE)


def _time_point_minutes(token: pd.Series) -> pd.Series:
    """'0' -> 0, '2h' / '2t' -> 120, '1.5h' -> 90, "30'" -> 30 (as int strings)."""
    token = token.str.replace(r"\s+", "", regex=True)
    number = pd.to_numeric(token.str.rstrip("ht'"), errors="coerce")
    minutes = np.where(token.str.endswith(("h", "t")), number * 60, number)
    return pd.Series(minutes, index=token.index).round().astype("int64").astype(str)


def extract_measurement(df: pd.DataFrame, verbose: bool = False) -> pd.DataFrame:
    """Populate MEASUREMENT_VALUE from MEASUREMENT_FREE_TEXT where it's currently missing.

    MEASUREMENT_FREE_TEXT   -> MEASUREMENT_VALUE  MEASUREMENT_UNIT  IS_VALUE_EXTRACTED  IS_UNIT_EXTRACTED
    "4.9"                   -> 4.9                NA                1                   0
    "tulos: 4.82 e12/l"     -> 4.82               e12/l             1                   1
    "4.1 hyytynyt"          -> unchanged          NA                0                   0
    "6.1 (2h)"              -> 6.1                NA                1                   0   (p-gluk -> p-gluk-120min)

    A time point in brackets after the value (config.FREE_TEXT_TIME_POINT_RE) is taken out of the text and appended to
    TEST_NAME_ABBREVIATION (the name as sent stays in source::TEST_NAME_ABBREVIATION), so a 2h glucose value is not
    read as a plain glucose: the time-specific name gets its own injection and harmonisation table row.

    The trailing text is cleaned via normalize_unit_candidate() and only kept as a unit if it's a
    known unit: one the run's own unit column sends often enough (reference_data.get_known_units()),
    not one the harmonisation table happens to convert, so the table never decides which units reach
    the summaries it is built from.
    """
    ft_col = "MEASUREMENT_FREE_TEXT"
    value_col = "MEASUREMENT_VALUE"
    unit_col = "MEASUREMENT_UNIT"

    text = df[ft_col].astype(str).str.lower().str.strip()
    for pattern in config.FREE_TEXT_RESULT_STRINGS:
        text = text.str.replace(rf"^\s*{pattern}\s*", "", regex=True)
    for pattern, replacement in config.FREE_TEXT_MEASUREMENT_REPLACEMENTS:
        text = text.str.replace(pattern, replacement, regex=True)

    parts = text.str.extract(_VALUE_TRAILING_RE)
    parts.columns = ["num", "trailing"]
    numeric = pd.to_numeric(parts["num"], errors="coerce")
    trailing_candidate = normalize_unit_candidate(parts["trailing"].fillna("NA"))

    valid_units = reference_data.get_known_units()
    is_missing = df[value_col] == "NA"

    # value (time point) [unit]: the time goes into the test name, the rest is read as below
    tp = text.str.extract(_TIME_POINT_RE)
    tp.columns = ["num", "time", "trailing"]
    tp_numeric = pd.to_numeric(tp["num"], errors="coerce")
    tp_unit = normalize_unit_candidate(tp["trailing"].fillna("NA"))
    is_time_point = is_missing & tp_numeric.notna() & ((tp_unit == "NA") | tp_unit.isin(valid_units))
    if is_time_point.any():
        minutes = _time_point_minutes(tp.loc[is_time_point, "time"])
        suffix = minutes.map(lambda m: config.FREE_TEXT_TIME_POINT_SUFFIX.format(minutes=m))
        named = is_time_point & (df["TEST_NAME_ABBREVIATION"] != "NA")
        df.loc[named, "TEST_NAME_ABBREVIATION"] = df.loc[named, "TEST_NAME_ABBREVIATION"] + suffix.loc[named[named].index]
        numeric = numeric.where(~is_time_point, tp_numeric)
        trailing_candidate = trailing_candidate.where(~is_time_point, tp_unit)

    is_bare_number = numeric.notna() & (trailing_candidate == "NA")
    is_number_plus_unit = numeric.notna() & trailing_candidate.isin(valid_units)
    can_extract = is_bare_number | is_number_plus_unit

    is_extracted = is_missing & can_extract

    df["IS_VALUE_EXTRACTED"] = np.where(is_extracted, "1", "0")
    df.loc[is_extracted, value_col] = numeric.loc[is_extracted].astype(str)

    inject_idx = is_extracted & is_number_plus_unit & (df[unit_col] == "NA")
    df["IS_UNIT_EXTRACTED"] = np.where(inject_idx, "1", "0")
    df.loc[inject_idx, unit_col] = trailing_candidate.loc[inject_idx]

    if verbose:
        print(f"[harmonization] {is_extracted.sum()}/{len(df)} MEASUREMENT_VALUE extracted from free text")
        print(f"[harmonization] {inject_idx.sum()} with MEASUREMENT_UNIT recovered from free text")

    return df


def add_qc_note(df: pd.DataFrame, idx: pd.Index, notes: pd.Series) -> None:
    """Append notes to QC_NOTES at idx, creating the column (as "NA") if it doesn't exist yet.

    Concatenates with ";" when a row already has a note there, so filters running at different
    stages can each layer their own note onto the same row without clobbering earlier ones.
    """
    if "QC_NOTES" not in df.columns:
        df["QC_NOTES"] = "NA"

    if idx.empty:
        return

    existing = df.loc[idx, "QC_NOTES"]
    is_first_note = existing == "NA"
    df.loc[idx, "QC_NOTES"] = np.where(is_first_note, notes, existing + ";" + notes)


def inject_missing_unit(df: pd.DataFrame, verbose: bool = False) -> pd.DataFrame:
    """Assign MEASUREMENT_UNIT to rows with a value but no unit.

    The unit is guessed by comparing a test's no-unit values against the value distributions
    of other units seen for that same test name. See the FINNGEN/kanta_lab_injection README.
    """
    df["cleaned-pre-inj::MEASUREMENT_UNIT"] = df["MEASUREMENT_UNIT"]

    is_eligible = (df["MEASUREMENT_VALUE"] != "NA") & (df["MEASUREMENT_UNIT"] == "NA")
    table = reference_data.get_injection_table()

    is_candidate = is_eligible & df["TEST_NAME_ABBREVIATION"].isin(table.index)
    test_name = df.loc[is_candidate, "TEST_NAME_ABBREVIATION"]
    value = pd.to_numeric(df.loc[is_candidate, "MEASUREMENT_VALUE"], errors="coerce")

    cutoff = test_name.map(table["CUTOFF"])
    is_low_side = value < cutoff
    low_unit = test_name.map(table["LOW_UNIT"])
    high_unit = test_name.map(table["HIGH_UNIT"])
    assigned_unit = low_unit.where(is_low_side, high_unit)

    has_unit = assigned_unit.notna()
    inject_idx = has_unit[has_unit].index

    df.loc[inject_idx, "MEASUREMENT_UNIT"] = assigned_unit.loc[inject_idx]

    bc = test_name.map(table["BIMODAL_BC"])
    overlap = test_name.map(table["BIMODAL_OVERLAP"])
    needs_note = has_unit & (overlap > 0)
    note_idx = needs_note[needs_note].index
    notes = pd.Series(
        [
            f"bimodal_split (BC={b:.3g}, overlap={o:.3g}%)"
            for b, o in zip(bc.loc[note_idx], overlap.loc[note_idx])
        ],
        index=note_idx,
    )
    add_qc_note(df, note_idx, notes)

    if verbose:
        print(f"[harmonization] unit injected: {int(has_unit.sum())} ({int(needs_note.sum())} with overlap noted)")
    return df


def snapshot_post_inj_unit(df: pd.DataFrame, verbose: bool = False) -> pd.DataFrame:
    """Snapshot MEASUREMENT_UNIT into cleaned-post-inj::MEASUREMENT_UNIT, right after primary
    (TEST_NAME-level statistical) injection but before the secondary abbreviation-based fix.

    Counterpart to cleaned-pre-inj::MEASUREMENT_UNIT (snapshotted at the top of
    inject_missing_unit, i.e. before primary injection): together the two columns isolate
    exactly what primary injection changed, independent of whatever the secondary fix
    (harmonise()'s unit fix) does to the same column right after this. This is the
    state secondary injection's own statistical re-validation needs to bootstrap from — the
    unit each row had *before* any secondary-fix rule was ever applied to it.
    """
    df["cleaned-post-inj::MEASUREMENT_UNIT"] = df["MEASUREMENT_UNIT"]
    return df


def harmonise(df: pd.DataFrame, verbose: bool = False) -> pd.DataFrame:
    """Look up each row's (TEST_NAME_ABBREVIATION, MEASUREMENT_UNIT) in the harmonisation table
    (reference_data.get_harmonisation_lookup(); the unit is the one after primary injection) and apply it:

    1. unit fix (secondary injection): MEASUREMENT_UNIT <- the table's UNIT where it differs, whatever the
       mapping status (the unit before it stays in cleaned-post-inj::MEASUREMENT_UNIT). E.g. b-hkr "osuus" -> "ratio",
       p-krea "mmol/l" -> "umol/l", -cdt "NA" -> "mg/l".
    2. mapping: harmonization_omop::OMOP_ID (the concept if APPROVED, "0" if matched but not approved, "NA" if
       no row), OMOP_QUANTITY, MAPPING_STATUS, and for APPROVED rows the concept's OMOP_NAME, VOCABULARY_ID and LOINC group(s)
       GROUP_CONCEPT_ID / GROUP_CONCEPT_NAME (";"-joined when several).
    3. conversion (APPROVED rows with a CONVERSION): harmonization_omop::MEASUREMENT_UNIT and
       harmonization_omop::MEASUREMENT_VALUE = value x factor, or the formula in X (rounded to 2 decimals).

    TEST    UNIT     VALUE  ->  UNIT    OMOP_ID   H_UNIT  H_VALUE
    b-hkr   osuus    0.41   ->  ratio   3009542   %       41
    p-krea  mmol/l   80     ->  umol/l  3020564   umol/L  80
    b-hb    e9/l     140    ->  e9/l    0         NA      NA        (NOT-APPROVED)
    xx-new  g/l      5      ->  g/l     NA        NA      NA        (no row)
    """
    lookup = reference_data.get_harmonisation_lookup()
    keys = pd.MultiIndex.from_arrays([df["TEST_NAME_ABBREVIATION"], df["MEASUREMENT_UNIT"]])
    matched = lookup.reindex(keys).set_axis(df.index)
    is_matched = matched["UNIT"].notna()

    # 1. unit fix
    is_fix = is_matched & (matched["UNIT"] != df["MEASUREMENT_UNIT"])
    fix_idx = df.index[is_fix]
    df.loc[fix_idx, "MEASUREMENT_UNIT"] = matched.loc[fix_idx, "UNIT"]

    # 2. mapping
    for col in ("harmonization_omop::OMOP_ID", "harmonization_omop::OMOP_NAME", "harmonization_omop::OMOP_QUANTITY",
                "harmonization_omop::MAPPING_STATUS", "harmonization_omop::VOCABULARY_ID",
                "harmonization_omop::GROUP_CONCEPT_ID", "harmonization_omop::GROUP_CONCEPT_NAME",
                "harmonization_omop::MEASUREMENT_UNIT"):
        df[col] = matched[col].fillna("NA").astype(str)

    # 3. conversion
    factor = matched["harmonization_omop::CONVERSION_FACTOR"].fillna("NA").astype(str)
    df["harmonization_omop::CONVERSION_FACTOR"] = factor

    # MEASUREMENT_VALUE is Arrow-backed (string[pyarrow]) from the parquet read, so a
    # non-numeric string like "NA" coerces to a NaN *value* that pyarrow's own validity
    # bitmap still marks as "not null" -- .notna() on the raw pd.to_numeric() result would
    # then wrongly report True for every unit-less row. Casting to plain float64 first
    # switches to standard IEEE NaN semantics, where .notna() correctly excludes it.
    value = pd.to_numeric(df["MEASUREMENT_VALUE"], errors="coerce").astype("float64")
    has_conversion = (factor != "NA") & value.notna()
    is_formula = factor.str.contains("X", regex=False)

    converted = pd.Series(np.nan, index=df.index, dtype=float)

    formula_idx = df.index[has_conversion & is_formula]
    converted.loc[formula_idx] = [
        round(reference_data.apply_conversion(f, v), 2)
        for f, v in zip(factor.loc[formula_idx], value.loc[formula_idx])
    ]

    numeric_idx = df.index[has_conversion & ~is_formula]
    converted.loc[numeric_idx] = pd.to_numeric(factor.loc[numeric_idx], errors="coerce") * value.loc[numeric_idx]

    df["harmonization_omop::MEASUREMENT_VALUE"] = np.where(converted.notna(), converted.astype(str), "NA")

    if verbose:
        n_approved = int((~df["harmonization_omop::OMOP_ID"].isin(["NA", "0"])).sum())
        print(
            f"[harmonization] harmonise: {int(is_matched.sum())}/{len(df)} rows in the table "
            f"({n_approved} approved), {len(fix_idx)} units fixed, {int(converted.notna().sum())} values converted "
            f"({len(formula_idx)} formula, {len(numeric_idx)} factor)"
        )
    return df


def run(df: pd.DataFrame, verbose: bool = False) -> pd.DataFrame:
    df = (
        df.pipe(extract_measurement, verbose)
        .pipe(inject_missing_unit, verbose)
        .pipe(snapshot_post_inj_unit, verbose)
        .pipe(harmonise, verbose)
        .pipe(check_unit_convertible, verbose)
    )
    return df

import re

import numpy as np
import pandas as pd

from kanta import config
from kanta.engine import reference_data


def _strip_unit_chars(series: pd.Series) -> pd.Series:
    """Remove stray characters from a MEASUREMENT_UNIT-like string series, then lowercase
    non-NA values."""
    pattern = "(" + "|".join(re.escape(char) for char in config.UNIT_STRIP_CHARS) + ")"
    series = series.replace(pattern, "", regex=True).replace(r"^\s*$", "NA", regex=True)

    is_not_na = series != "NA"
    series.loc[is_not_na] = series.loc[is_not_na].str.lower()
    return series


def _apply_unit_fixes(series: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Fix a MEASUREMENT_UNIT-like string series: exact-match dictionary lookup, then regex
    clean-up. Returns (fixed_series, is_mapped)."""
    unit_map = reference_data.get_unit_map()
    is_mapped = series.isin(unit_map)
    series = series.copy()
    series.loc[is_mapped] = series.loc[is_mapped].map(unit_map)

    for pattern, replacement in config.UNIT_REPLACEMENTS:
        series.loc[~is_mapped] = series.loc[~is_mapped].replace(pattern, replacement, regex=True)

    return series, is_mapped


def normalize_unit_candidate(series: pd.Series) -> pd.Series:
    """Apply the same cleaning fix_unit.run() applies to MEASUREMENT_UNIT to an arbitrary
    candidate string (e.g. a unit token pulled from free text). No logging — a candidate
    isn't a row's real unit yet."""
    return _apply_unit_fixes(_strip_unit_chars(series))[0]


def describe_units(units: pd.Series) -> pd.DataFrame:
    """What the unit cleaning makes of each value (as fix_unit receives it: filter_minimal's whitespace and NA
    keywords done), by value: "stripped" after the character strip and lower-casing, "cleaned" after unit_mapping.txt
    and UNIT_REPLACEMENTS, and "how" the step that changed it ("unit_map" / "unit_regex", "" when unchanged).
    The run's unit lookup (reference_data.get_unit_lookup()) and scripts/units/unit_mapping_review.py both use it."""
    units = units.astype(object).reset_index(drop=True)
    stripped = _strip_unit_chars(units.copy())
    cleaned, is_mapped = _apply_unit_fixes(stripped)
    how = np.where(stripped.values == cleaned.values, "", np.where(is_mapped.values, "unit_map", "unit_regex"))
    return pd.DataFrame({"unit": units.values, "stripped": stripped.values, "cleaned": cleaned.values, "how": how})


def strip_unit_characters(df: pd.DataFrame) -> pd.DataFrame:
    """Remove stray characters from MEASUREMENT_UNIT, then lowercase non-NA values."""
    df["MEASUREMENT_UNIT"] = _strip_unit_chars(df["MEASUREMENT_UNIT"])
    return df


def fix_measurement_unit(df: pd.DataFrame) -> pd.DataFrame:
    """Fix MEASUREMENT_UNIT: exact-match dictionary lookup, then regex clean-up on the rest."""
    df["MEASUREMENT_UNIT"] = _apply_unit_fixes(df["MEASUREMENT_UNIT"])[0]
    return df


def apply_unit_lookup(df: pd.DataFrame, lookup: pd.DataFrame) -> pd.DataFrame:
    """strip_unit_characters + fix_measurement_unit through the run's unit lookup (reference_data.get_unit_lookup():
    every distinct unit value of the input, processed once): one dictionary lookup per row, the same result. A value
    missing from the lookup (it cannot happen when the lookup comes from the same input) is processed row by row."""
    col = "MEASUREMENT_UNIT"
    in_lookup = df[col].isin(lookup.index)
    if not in_lookup.all():
        rest = df.loc[~in_lookup].copy()
        rest = fix_measurement_unit(strip_unit_characters(rest))
        df.loc[~in_lookup, col] = rest[col]
    if in_lookup.any():
        df.loc[in_lookup, col] = df.loc[in_lookup, col].map(lookup["cleaned"]).astype(df[col].dtype)
    return df


def fix_test_outcome(df: pd.DataFrame) -> pd.DataFrame:
    """Rewrite TEST_OUTCOME codes to their standard AR/LABRA equivalent (< -> L, > -> H).

    Every other raw value passes through unchanged.
    """
    col = "TEST_OUTCOME"
    is_mapped = df[col].isin(config.TEST_OUTCOME_MAP)
    df.loc[is_mapped, col] = df.loc[is_mapped, col].map(config.TEST_OUTCOME_MAP)
    return df


def run(df: pd.DataFrame, verbose: bool = False) -> pd.DataFrame:
    lookup = reference_data.get_unit_lookup()
    before = df["MEASUREMENT_UNIT"].copy() if verbose else None
    if lookup is not None:
        df = df.pipe(apply_unit_lookup, lookup).pipe(fix_test_outcome)
    else:  # outside an engine run: no lookup, row by row
        df = df.pipe(strip_unit_characters).pipe(fix_measurement_unit).pipe(fix_test_outcome)
    if verbose:
        print(f"[fix_unit] {int((before != df['MEASUREMENT_UNIT']).sum())} units changed (strip + dictionary + regex)")
    return df

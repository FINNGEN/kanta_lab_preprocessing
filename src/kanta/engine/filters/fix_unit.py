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
    The run's unit lookup (reference_data.get_unit_lookup()) and kanta.report.unit_review both use it."""
    units = units.astype(object).reset_index(drop=True)
    stripped = _strip_unit_chars(units.copy())
    cleaned, is_mapped = _apply_unit_fixes(stripped)
    how = np.where(stripped.values == cleaned.values, "", np.where(is_mapped.values, "unit_map", "unit_regex"))
    return pd.DataFrame({"unit": units.values, "stripped": stripped.values, "cleaned": cleaned.values, "how": how})


def clean_unit_column(df: pd.DataFrame) -> pd.DataFrame:
    """MEASUREMENT_UNIT through the unit cleaning (describe_units' "cleaned"), each distinct value once: through the
    run's unit lookup (reference_data.get_unit_lookup(), built from the same input), else over the chunk's own values
    (outside an engine run)."""
    col = df["MEASUREMENT_UNIT"]
    lookup = reference_data.get_unit_lookup()
    if lookup is None or not col.isin(lookup.index).all():
        lookup = describe_units(pd.Series(col.unique())).set_index("unit")
    df["MEASUREMENT_UNIT"] = col.map(lookup["cleaned"]).astype(col.dtype)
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
    before = df["MEASUREMENT_UNIT"].copy() if verbose else None
    df = df.pipe(clean_unit_column).pipe(fix_test_outcome)
    if verbose:
        print(f"[fix_unit] {int((before != df['MEASUREMENT_UNIT']).sum())} units changed (strip + dictionary + regex)")
    return df

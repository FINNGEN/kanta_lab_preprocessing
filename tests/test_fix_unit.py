"""Unit cleaning (fix_unit): the mapping first, then the config regexes on what the mapping didn't match."""
import pandas as pd

from kanta.engine import reference_data
from kanta.engine.filters.fix_unit import normalize_unit_candidate


def test_celsius_gets_one_degree_sign(monkeypatch):
    monkeypatch.setattr(reference_data, "_CACHE_DIR", None)
    reference_data.get_unit_map.cache_clear()
    try:
        # "c" / "C" are mapping rows; "°c" isn't, so it reaches the regexes (which once made it "°°c")
        out = normalize_unit_candidate(pd.Series(["c", "C", "°c", "°C"], dtype=object))
    finally:
        reference_data.get_unit_map.cache_clear()
    assert out.tolist() == ["°c", "°c", "°c", "°c"]


def test_creatinine_ratios_and_inr(monkeypatch):
    monkeypatch.setattr(reference_data, "_CACHE_DIR", None)
    reference_data.get_unit_map.cache_clear()
    cases = {
        "ug/gkreat": "ug/g",            # regex: krea alone once left a stray t (ug/gt)
        "µg/gkreatiniini": "ug/g",      # mapping row, once frozen as ug/gtiniini
        "mg/mmolkreatiniini": "mg/mmol",
        "nmol/mmolkrea": "nmol/mmol",   # mapping row
        "inr-yksikkö": "inr",           # regex: the yks rule made it inr-u
        "inr-arvo": "inr",              # mapping row
        "INR": "inr",
    }
    try:
        out = normalize_unit_candidate(pd.Series(list(cases), dtype=object))
    finally:
        reference_data.get_unit_map.cache_clear()
    assert dict(zip(cases, out)) == cases

"""Unit cleaning (fix_unit): the mapping first, then the config regexes on what the mapping didn't match."""
import pandas as pd

from kanta.engine.filters.fix_unit import normalize_unit_candidate


def test_celsius_gets_one_degree_sign(fresh_refs):
    # "c" / "C" are mapping rows; "°c" isn't, so it reaches the regexes (which once made it "°°c")
    out = normalize_unit_candidate(pd.Series(["c", "C", "°c", "°C"], dtype=object))
    assert out.tolist() == ["°c", "°c", "°c", "°c"]


def test_creatinine_ratios_and_inr(fresh_refs):
    cases = {
        "ug/gkreat": "ug/g",            # regex: krea alone once left a stray t (ug/gt)
        "µg/gkreatiniini": "ug/g",      # mapping row, once frozen as ug/gtiniini
        "mg/mmolkreatiniini": "mg/mmol",
        "nmol/mmolkrea": "nmol/mmol",   # mapping row
        "inr-yksikkö": "inr",           # regex: the yks rule made it inr-u
        "inr-arvo": "inr",              # mapping row
        "INR": "inr",
    }
    out = normalize_unit_candidate(pd.Series(list(cases), dtype=object))
    assert dict(zip(cases, out)) == cases

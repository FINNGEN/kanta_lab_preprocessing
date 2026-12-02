"""Free text with a time point in brackets ("6.1 (2h)"): value extracted, time appended to the test name."""
import pandas as pd

from kanta.engine import reference_data
from kanta.engine.filters.harmonization import extract_measurement


def test_time_point_goes_into_the_test_name(monkeypatch):
    monkeypatch.setattr(reference_data, "_CACHE_DIR", None)
    monkeypatch.setattr(reference_data, "get_known_units", lambda *a, **k: {"mmol/l", "nmol/l"})
    reference_data.get_unit_map.cache_clear()
    cases = [
        # free text                              test        -> value  unit      test name
        ("5.4 (0)",                              "p-gluk",     "5.4", "NA",     "p-gluk-0min"),
        ("6.1 (2h)",                             "p-gluk",     "6.1", "NA",     "p-gluk-120min"),
        ("11.2 (1h)",                            "p-gluk",     "11.2", "NA",    "p-gluk-60min"),
        ("5,9(2t)",                              "oma-p-gluk", "5.9", "NA",     "oma-p-gluk-120min"),
        ("6.0 (1,5h)",                           "glukoosi",   "6.0", "NA",     "glukoosi-90min"),
        ("7.2 (120')",                           "p-gluk",     "7.2", "NA",     "p-gluk-120min"),
        ("5.1 (0')",                             "p-gluk",     "5.1", "NA",     "p-gluk-0min"),
        ("tutkimuksen tulos: 5.3 (0') mmol/l",   "p-glukoosi", "5.3", "mmol/l", "p-glukoosi-0min"),
        ("resultat: 8.8 (2h) mmol/l",            "p-gluk",     "8.8", "mmol/l", "p-gluk-120min"),
        ("412 (0)",                              "p-korsol",   "412.0", "NA",   "p-korsol-0min"),
        # not a time point: left as before (no value, name unchanged)
        ("6.4 (2h p.p.)",                        "p-gluk",     "NA",  "NA",     "p-gluk"),
        ("5.0 (ei paasto)",                      "p-gluk",     "NA",  "NA",     "p-gluk"),
        ("7.2 (55)",                             "oma-ghba1c", "NA",  "NA",     "oma-ghba1c"),
        ("12 (08:00)",                           "s-korsol",   "NA",  "NA",     "s-korsol"),
        ("6.1 (2h) hyytynyt",                    "p-gluk",     "NA",  "NA",     "p-gluk"),
        # plain texts unchanged
        ("4.9",                                  "p-gluk",     "4.9", "NA",     "p-gluk"),
        ("4.82 mmol/l",                          "p-gluk",     "4.82", "mmol/l", "p-gluk"),
    ]
    df = pd.DataFrame({
        "MEASUREMENT_FREE_TEXT": [c[0] for c in cases],
        "TEST_NAME_ABBREVIATION": [c[1] for c in cases],
        "MEASUREMENT_VALUE": "NA",
        "MEASUREMENT_UNIT": "NA",
    })
    try:
        out = extract_measurement(df.copy())
    finally:
        reference_data.get_unit_map.cache_clear()
    got = list(zip(out["MEASUREMENT_FREE_TEXT"], out["MEASUREMENT_VALUE"], out["MEASUREMENT_UNIT"],
                   out["TEST_NAME_ABBREVIATION"]))
    want = [(c[0], c[2], c[3], c[4]) for c in cases]
    assert got == want


def test_time_point_only_when_the_value_is_missing(monkeypatch):
    monkeypatch.setattr(reference_data, "_CACHE_DIR", None)
    monkeypatch.setattr(reference_data, "get_known_units", lambda *a, **k: {"mmol/l"})
    df = pd.DataFrame({"MEASUREMENT_FREE_TEXT": ["6.1 (2h)"], "TEST_NAME_ABBREVIATION": ["p-gluk"],
                       "MEASUREMENT_VALUE": ["6.1"], "MEASUREMENT_UNIT": ["mmol/l"]})
    out = extract_measurement(df.copy())
    assert out.loc[0, "TEST_NAME_ABBREVIATION"] == "p-gluk"

"""The harmonisation table (kanta_lab_harmonisation harmonisationTable.tsv): loading, validation, the engine
lookup (filters/harmonization.py harmonise) and the omop_qc threshold rescaling, on a small synthetic table."""

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from kanta import config
from kanta.engine import reference_data
from kanta.engine.filters import harmonization, qc

COLS = ["mapping_status", "TEST_NAME", "MEASUREMENT_UNIT", "UNIT", "unit_fix_reasoning", "concept_id",
        "ignore_undecided_reason", "concept_code", "concept_name", "vocabulary_id", "is_panel", "has_component",
        "has_property", "group_concept_id", "group_concept_code", "group_concept_name", "target_unit",
        "target_unit_source", "HARMONISED_UNIT", "CONVERSION", "mapping_warning_messages"]
# status, test, unit, fixed unit, concept, property, harmonised unit, conversion
ROWS = [
    ("MAPPED", "b-hb", "g/l", "g/l", "3000963", "Mass Concentration", "g/L", "1"),
    ("MAPPED", "b-hb", "", "", "3000963", "Mass Concentration", "", ""),
    ("NOT-MAPPED", "b-hb", "e9/l", "e9/l", "3000963", "Mass Concentration", "", ""),
    ("MAPPED", "b-hkr", "osuus", "ratio", "3009542", "Volume Fraction", "%", "100"),
    ("MAPPED", "p-krea", "mmol/l", "umol/l", "3020564", "Substance Concentration", "umol/L", "1"),
    ("MAPPED", "-cdt", "", "mg/l", "3025059", "Mass Concentration", "mg/L", "1"),
    ("MAPPED", "b-hba1c,tk", "", "mmol/mol", "3004410", "Mass fraction", "%", "(X+23.50)/10.93"),
    ("MAPPED", "ab-pco2", "kpa", "kpa", "3027946", "Partial Pressure", "mm[Hg]", "7.500637554"),
    ("IGNORE", "-h-ind", "index", "index", "3052851", "Arbitrary Concentration", "", ""),
    ("ERROR:MissingConversion", "cu-alb", "ug/min", "ug/min", "3050449", "Mass Rate", "", ""),
    ("IGNORE", "zz-ignored", "g/l", "g/l", "0", "", "", ""),
    ("UNDECIDED", "zz-undecided", "g/l", "g/l", "3000963", "Mass Concentration", "g/L", "1"),
]


def table(rows=ROWS) -> pd.DataFrame:
    out = []
    for status, test, unit, fixed, concept, prop, h_unit, conv in rows:
        r = dict.fromkeys(COLS, "")
        r.update(mapping_status=status, TEST_NAME=test, MEASUREMENT_UNIT=unit, UNIT=fixed, concept_id=concept,
                 concept_name=f"concept {concept}", has_property=prop, target_unit=h_unit, HARMONISED_UNIT=h_unit,
                 CONVERSION=conv)
        if concept != "0":
            r.update(vocabulary_id="LOINC", group_concept_id=f"9{concept}", group_concept_name=f"group of {concept}")
        if test == "b-hba1c,tk":  # a concept in two LOINC groups
            r.update(group_concept_id="91;92", group_concept_name="group one;group two")
        out.append(r)
    return pd.DataFrame(out, columns=COLS)


@pytest.fixture
def harm_file(tmp_path, monkeypatch, fresh_refs):
    """Point the engine at a synthetic harmonisation table, no pickle cache."""

    def write(rows=ROWS, df=None):
        path = tmp_path / "harmonisationTable.tsv"
        (table(rows) if df is None else df).to_csv(path, sep="\t", index=False)
        monkeypatch.setattr(config, "HARMONISATION_TABLE_FILE", path)
        fresh_refs()
        return path

    return write


def chunk(rows) -> pd.DataFrame:
    """Engine-like chunk after primary injection: Arrow-backed strings, "NA" for missing."""
    df = pd.DataFrame(rows, columns=["TEST_NAME_ABBREVIATION", "MEASUREMENT_UNIT", "MEASUREMENT_VALUE"])
    df.insert(0, "ROWID", [str(i) for i in range(len(df))])
    df.insert(1, "_rowid_source", df["ROWID"])
    return df.astype(pd.ArrowDtype(pa.string()))


def run(rows):
    return harmonization.harmonise(chunk(rows))


def test_load_turns_empty_into_na(harm_file):
    harm_file()
    t = reference_data.get_harmonisation_table()
    assert len(t) == len(ROWS)
    assert not (t == "").any().any()
    lk = reference_data.get_harmonisation_lookup()
    assert lk.loc[("b-hb", "NA"), "harmonization_omop::OMOP_ID"] == "3000963"
    assert lk.loc[("-cdt", "NA"), "UNIT"] == "mg/l"


def test_lookup_status_rules(harm_file):
    harm_file()
    lk = reference_data.get_harmonisation_lookup()
    row = lambda k: lk.loc[k].to_dict()  # noqa: E731
    assert row(("b-hb", "e9/l"))["harmonization_omop::OMOP_ID"] == "0"  # NOT-MAPPED
    assert row(("b-hb", "e9/l"))["harmonization_omop::CONVERSION_FACTOR"] == "NA"
    assert row(("-h-ind", "index"))["harmonization_omop::OMOP_ID"] == "0"  # IGNORE
    assert row(("cu-alb", "ug/min"))["harmonization_omop::OMOP_ID"] == "0"  # ERROR:*
    undecided = row(("zz-undecided", "g/l"))  # a candidate concept, not used
    assert undecided["harmonization_omop::MAPPING_STATUS"] == "UNDECIDED"
    assert undecided["harmonization_omop::OMOP_ID"] == "0" and undecided["harmonization_omop::CONVERSION_FACTOR"] == "NA"
    assert row(("b-hb", "NA"))["harmonization_omop::MEASUREMENT_UNIT"] == "NA"  # approved, no conversion
    assert row(("b-hkr", "osuus"))["harmonization_omop::CONVERSION_FACTOR"] == "100"


def test_harmonise_rows(harm_file):
    harm_file()
    out = run([
        ("b-hb", "g/l", "140"),          # plain mapping
        ("b-hkr", "osuus", "0.41"),      # unit fix + factor
        ("p-krea", "mmol/l", "80"),      # wrong unit fixed, factor 1
        ("-cdt", "NA", "1.2"),           # unit injected by test name
        ("b-hba1c,tk", "NA", "48"),      # formula
        ("ab-pco2", "kpa", "5.3"),       # scale change
        ("b-hb", "e9/l", "140"),         # NOT-MAPPED
        ("cu-alb", "ug/min", "20"),      # ERROR:*
        ("b-hb", "NA", "140"),           # approved, no unit: concept but no harmonised value
        ("xx-new", "g/l", "5"),          # not in the table
        ("b-hb", "g/l", "NA"),           # no value
    ])
    o = out.astype(str)
    assert o["MEASUREMENT_UNIT"].tolist() == ["g/l", "ratio", "umol/l", "mg/l", "mmol/mol", "kpa", "e9/l", "ug/min",
                                              "NA", "g/l", "g/l"]
    assert o["harmonization_omop::OMOP_ID"].tolist() == ["3000963", "3009542", "3020564", "3025059", "3004410",
                                                         "3027946", "0", "0", "3000963", "NA", "3000963"]
    assert o["harmonization_omop::OMOP_NAME"].tolist()[:2] == ["concept 3000963", "concept 3009542"]
    assert o["harmonization_omop::OMOP_NAME"].tolist()[6:10] == ["NA", "NA", "concept 3000963", "NA"]
    assert o["harmonization_omop::MAPPING_STATUS"].tolist()[6:8] == ["NOT-MAPPED", "ERROR:MissingConversion"]
    # vocabulary and LOINC group(s): MAPPED rows only, ";"-joined as in the table
    assert o["harmonization_omop::GROUP_CONCEPT_ID"].tolist() == ["93000963", "93009542", "93020564", "93025059", "91;92",
                                                                  "93027946", "NA", "NA", "93000963", "NA", "93000963"]
    assert o["harmonization_omop::GROUP_CONCEPT_NAME"].tolist()[4] == "group one;group two"
    assert o["harmonization_omop::VOCABULARY_ID"].tolist()[6:10] == ["NA", "NA", "LOINC", "NA"]
    assert o["harmonization_omop::OMOP_QUANTITY"].tolist()[9] == "NA"
    assert o["harmonization_omop::MEASUREMENT_UNIT"].tolist() == ["g/L", "%", "umol/L", "mg/L", "%", "mm[Hg]", "NA",
                                                                  "NA", "NA", "NA", "g/L"]
    hv = pd.to_numeric(o["harmonization_omop::MEASUREMENT_VALUE"], errors="coerce").to_numpy()
    expected = [140, 41, 80, 1.2, round((48 + 23.50) / 10.93, 2), 5.3 * 7.500637554, np.nan, np.nan, np.nan, np.nan,
                np.nan]
    np.testing.assert_allclose(hv, expected, rtol=1e-9)


def test_old_status_names_read_as_new(harm_file):
    """A table from before 2026-12 (APPROVED / NOT-APPROVED) gives the same lookup as one with MAPPED / NOT-MAPPED."""
    harm_file()
    new = reference_data.get_harmonisation_lookup().copy()
    old = [({"MAPPED": "APPROVED", "NOT-MAPPED": "NOT-APPROVED"}.get(r[0], r[0]),) + r[1:] for r in ROWS]
    harm_file(old)
    pd.testing.assert_frame_equal(reference_data.get_harmonisation_lookup(), new)
    assert set(new["harmonization_omop::MAPPING_STATUS"]) >= {"MAPPED", "NOT-MAPPED"}


def test_unit_fix_applies_whatever_the_status(harm_file):
    harm_file(ROWS + [("NOT-MAPPED", "u-x", "osuus", "ratio", "1", "Ratio", "", "")])
    out = run([("u-x", "osuus", "0.5")])
    assert out["MEASUREMENT_UNIT"].astype(str).tolist() == ["ratio"]
    assert out["harmonization_omop::OMOP_ID"].astype(str).tolist() == ["0"]
    assert out["harmonization_omop::MEASUREMENT_VALUE"].astype(str).tolist() == ["NA"]


def test_validation_duplicate_key(harm_file):
    harm_file(ROWS + [ROWS[0]])
    with pytest.raises(ValueError, match="share a"):
        reference_data.get_harmonisation_table()


def test_validation_bad_conversion(harm_file):
    harm_file(ROWS + [("MAPPED", "p-bad", "g/l", "g/l", "1", "Mass Concentration", "g/L", "__import__('os')")])
    with pytest.raises(ValueError, match="CONVERSION"):
        reference_data.get_harmonisation_table()


def test_validation_unknown_status_and_missing_column(harm_file):
    harm_file(ROWS + [("MAYBE", "p-x", "g/l", "g/l", "1", "Mass Concentration", "g/L", "1")])
    with pytest.raises(ValueError, match="mapping_status"):
        reference_data.get_harmonisation_table()
    harm_file(df=table().drop(columns=["CONVERSION"]))
    with pytest.raises(ValueError, match="missing columns"):
        reference_data.get_harmonisation_table()


def test_is_valid_conversion():
    assert reference_data.is_valid_conversion("1000")
    assert reference_data.is_valid_conversion("7.500637554")
    assert reference_data.is_valid_conversion("(X+23.50)/10.93")
    assert reference_data.is_valid_conversion("NA")
    assert not reference_data.is_valid_conversion("abc")
    assert not reference_data.is_valid_conversion("X.__class__")


def test_concept_info(harm_file):
    harm_file()
    info = reference_data.concept_info_of(reference_data.get_harmonisation_table())
    assert info.loc["3009542", "HARMONISED_UNIT"] == "%"
    assert info.loc["3000963", "has_property"] == "Mass Concentration"
    assert "0" not in info.index


def test_omop_qc_rescaling_and_skipping(harm_file, fresh_refs, tmp_path, monkeypatch):
    harm_file()
    qc = pd.DataFrame([
        ("3027946", "20", ">", "kpa", "IMPLAUSIBLE_VALUE"),       # rescaled kPa -> mm[Hg]
        ("3027946", "0.5", "<", "mm[Hg]", "IMPLAUSIBLE_VALUE"),   # already in the harmonised unit
        ("3009542", "0.8", ">", "ratio", "IMPLAUSIBLE_VALUE"),    # ratio -> %
        ("3050449", "100000", ">", "ug/min", "WRONG_UNIT"),       # no conversion: skipped
        ("3000963", "50", "<", "e9/l", "IMPLAUSIBLE_VALUE"),      # NOT-MAPPED row: no conversion, skipped
        ("3000963", "300", ">", "NA", "IMPLAUSIBLE_VALUE"),       # untracked unit: as written
        ("3020564", "NA", "NA", "NA", "NA"),                      # placeholder
    ], columns=["harmonization_omop::OMOP_ID", "THRESHOLD", "SIDE", "UNIT", "QC_NOTES"])
    path = tmp_path / "omop_qc.tsv"
    qc.to_csv(path, sep="\t", index=False)
    monkeypatch.setattr(config, "OMOP_QC_FILE", path)
    fresh_refs()
    breakpoints, point_rules, registered = reference_data.get_compiled_omop_qc()
    bp = breakpoints.groupby("harmonization_omop::OMOP_ID")["threshold"].apply(list).to_dict()
    assert registered == {"3027946", "3009542", "3050449", "3000963", "3020564"}
    assert "3050449" not in bp
    assert bp["3027946"][1] == pytest.approx(0.5)
    assert bp["3027946"][2] == pytest.approx(np.nextafter(20 * 7.500637554, np.inf))
    assert bp["3009542"][1] == pytest.approx(np.nextafter(80.0, np.inf))
    assert bp["3000963"][1] == pytest.approx(np.nextafter(300.0, np.inf))


@pytest.fixture
def qc_file(harm_file, fresh_refs, tmp_path, monkeypatch):
    """Point the engine at an omop_qc.tsv of these (OMOP_ID, THRESHOLD, SIDE, UNIT, QC_NOTES) rules."""

    def write(rules):
        harm_file()
        path = tmp_path / "omop_qc.tsv"
        pd.DataFrame(rules, columns=["harmonization_omop::OMOP_ID", "THRESHOLD", "SIDE", "UNIT", "QC_NOTES"]).to_csv(
            path, sep="\t", index=False)
        monkeypatch.setattr(config, "OMOP_QC_FILE", path)
        fresh_refs()

    return write


def test_omop_qc_several_limits_per_side(qc_file):
    """Each value gets the note of the outermost limit it fails, whatever the order and units of the rows."""
    qc_file([
        ("3009542", "100", ">", "%", "IMPOSSIBLE_VALUE"),
        ("3009542", "0.01", "<", "ratio", "WRONG_UNIT"),          # < 1 %
        ("3009542", "75", ">", "%", "IMPLAUSIBLE_VALUE"),
        ("3009542", "0", "<=", "%", "IMPOSSIBLE_VALUE"),
        ("3009542", "42", "==", "%", "EXTRACTION_ISSUE"),
        ("3000963", "300", ">", "g/L", "IMPLAUSIBLE_VALUE"),      # another concept: its own bins
    ])
    want = [("-1", "0", "IMPOSSIBLE_VALUE"), ("0", "0", "IMPOSSIBLE_VALUE"), ("0.4", "0", "WRONG_UNIT"), ("1", "1", "NA"),
            ("40", "1", "NA"), ("42", "0", "EXTRACTION_ISSUE"), ("75", "1", "NA"), ("80", "0", "IMPLAUSIBLE_VALUE"),
            ("100", "0", "IMPLAUSIBLE_VALUE"), ("101", "0", "IMPOSSIBLE_VALUE"), ("NA", "1", "NA")]
    df = pd.DataFrame({"harmonization_omop::OMOP_ID": ["3009542"] * len(want) + ["3000963"],
                       "harmonization_omop::MEASUREMENT_VALUE": [w[0] for w in want] + ["0.4"],
                       "QC_PASS": "2", "QC_NOTES": "NA"})
    out = qc.flag_omop_qc(df)
    assert out[["QC_PASS", "QC_NOTES"]].values.tolist() == [[w[1], w[2]] for w in want] + [["1", "NA"]]


@pytest.mark.parametrize("rules, message", [
    ([("1", "<", "%"), ("0.01", "<", "ratio")], "two .* limits at 1"),
    ([("60", "<", "%"), ("50", ">", "%")], "no value can pass"),
])
def test_omop_qc_contradicting_limits(qc_file, rules, message):
    qc_file([("3009542", *r, "IMPLAUSIBLE_VALUE") for r in rules])
    with pytest.raises(ValueError, match=message):
        reference_data.get_compiled_omop_qc()


def test_convertible_units(harm_file):
    harm_file()
    units = reference_data.get_convertible_units()
    # source and fixed units of MAPPED rows with a conversion; nothing from rows that can't convert
    assert {"g/l", "osuus", "ratio", "mmol/l", "umol/l", "mg/l", "mmol/mol", "kpa"} == units
    assert "e9/l" not in units and "ug/min" not in units and "index" not in units and "NA" not in units


def test_known_units_from_the_column(harm_file, monkeypatch):
    harm_file(ROWS + [("MAPPED", "u-ph", "1", "1", "3015736", "pH", "1", "1")])
    column = pd.DataFrame({
        "cleaned":   ["mmol/l", "mmol/l", "mmol/24h", "0", "5170", "1.5", "NA", "atj/2h", "1"],
        "n_records": [60, 40, 500, 500, 500, 500, 500, 99, 31351],
    })
    monkeypatch.setattr(reference_data, "get_unit_lookup", lambda *a, **k: column)
    units = reference_data.get_known_units()
    # mmol/l reaches 100 records over two raw spellings; digits inside a unit are fine; the table's units count
    # whatever their count (UCUM 1 is the only bare number kept, from the table)
    assert {"mmol/l", "mmol/24h", "1", "g/l", "kpa", "ug/min", "index"} <= units
    assert not {"0", "5170", "1.5", "NA", "atj/2h"} & units  # bare numbers, and a unit under 100 records

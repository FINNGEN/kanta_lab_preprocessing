"""pos_text_mapping.tsv: the hand-reviewed free text -> IS_POS table, one row per text, and the engine's lookup of it
(outcome.extract_pos)."""
import csv

import pandas as pd
import pytest

from kanta import config
from kanta.engine import reference_data
from kanta.engine.filters import outcome

TEXT, POS = "MEASUREMENT_FREE_TEXT", "extracted::IS_POS"
COLUMNS = [TEXT, POS, "DECIDED", "TESTS", "COUNT", "Npeople", "NOTES"]


# ---------------------------------------------------------------- the committed table

@pytest.fixture(scope="module")
def raw():
    return config.POS_TEXT_MAP_FILE.read_bytes()


@pytest.fixture(scope="module")
def table():
    return pd.read_csv(config.POS_TEXT_MAP_FILE, sep="\t", dtype=str, keep_default_na=False, quoting=csv.QUOTE_NONE)


def test_columns_and_line_format(raw, table):
    assert list(table.columns) == COLUMNS
    assert b"\r" not in raw, "CRLF line endings (a spreadsheet export?): the table is LF"
    tabs = {line.count(b"\t") for line in raw.rstrip(b"\n").split(b"\n")}
    assert tabs == {len(COLUMNS) - 1}, f"rows with different column counts: {tabs}"


def test_every_text_has_enough_records(table):
    """NA: a text gone from the last tally, kept until its changed form is decided."""
    n = pd.to_numeric(table.loc[table["COUNT"] != "NA", "COUNT"])
    assert (n >= config.POS_TEXT_MIN_RECORDS).all()


# ---------------------------------------------------------------- the lookup

MOCK_TABLE = [
    ("NEGAT", "0"),
    ("+", "1"),
    ("+(pos)", "1"),
    ("pos", "1"),
    ("+/-", "NA"),                 # reviewed, no value: matches nothing
    ("A+(pos)", "NA", "0"),        # nobody looked yet: matches nothing
    ("<10 ug/g neg +", "0"),
]


@pytest.fixture
def table_file(tmp_path, monkeypatch, fresh_refs):
    """Write a pos/neg table of (text, IS_POS[, DECIDED]) rows and point the loader at it."""
    def write(rows, columns=COLUMNS):
        path = tmp_path / "pos_text_mapping.tsv"
        lines = ["\t".join(columns)] + ["\t".join([*r, "1"][:3] + ["u-prot", "10", "10", "NA"]) for r in rows]
        path.write_text("\n".join(lines) + "\n")
        monkeypatch.setattr(config, "POS_TEXT_MAP_FILE", path)
        fresh_refs()
        return path
    return write


@pytest.mark.parametrize("rows, message", [
    (MOCK_TABLE + [("NEGAT", "1")], "duplicate"),
    ([("NEGAT", "yes")], "IS_POS must be 0, 1 or NA"),
    ([("NEGAT", "0", "2")], "DECIDED must be 0 or 1"),
    ([("NEGAT", "0", "0")], "a 0/1 value is a decision"),
    ([('"neg"', "0")], "quote"),
])
def test_table_checks(table_file, rows, message):
    table_file(rows)
    with pytest.raises(ValueError, match=message):
        reference_data.get_pos_text_table()


def test_the_table_keyed_by_concept_is_refused(table_file):
    table_file([("*", "NEGAT")], columns=["harmonization_omop::OMOP_ID", TEXT, POS, "DECIDED", "COUNT", "Npeople", "NOTES"])
    with pytest.raises(ValueError, match="one row per text"):
        reference_data.get_pos_text_table()


def test_extract_pos(table_file):
    table_file(MOCK_TABLE)
    rows = [  # text, OMOP_ID, TEST_OUTCOME_TEXT so far, expected IS_POS, expected TEST_OUTCOME_TEXT
        ("NEGAT", "111", "NA", "0", "NA"),       # a pos/neg text: a value, no outcome text
        ("NEGAT", "NA", "NA", "0", "NA"),
        ("+", "111", "NA", "1", "+"),            # a "+" text with a value: also the outcome text
        ("+", "222", "NA", "1", "+"),            # the same on every test
        ("+", "NA", "NA", "1", "+"),             # and on a test with no concept
        ("+(pos)", "0", "NA", "1", "+(pos)"),
        ("+/-", "111", "NA", "NA", "NA"),
        ("A+(pos)", "111", "NA", "NA", "NA"),
        ("<10 ug/g neg +", "111", "<10ug/g", "0", "<10ug/g"),  # what extract_outcome found stays
        ("unknown", "111", "NA", "NA", "NA"),
    ]
    df = pd.DataFrame({TEXT: [r[0] for r in rows], "harmonization_omop::OMOP_ID": [r[1] for r in rows],
                       "extracted::TEST_OUTCOME_TEXT": [r[2] for r in rows]})
    out = outcome.extract_pos(df)
    assert out[POS].tolist() == [r[3] for r in rows]
    assert out["extracted::TEST_OUTCOME_TEXT"].tolist() == [r[4] for r in rows]

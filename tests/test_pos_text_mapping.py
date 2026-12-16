"""pos_text_mapping.tsv: the hand-reviewed (OMOP_ID, free text) -> IS_POS table (OMOP_ID "*" = any test), and the
engine's lookup of it (outcome.extract_pos)."""
import csv

import pandas as pd
import pytest

from kanta import config
from kanta.engine import reference_data
from kanta.engine.filters import outcome

OMOP, TEXT, POS = "harmonization_omop::OMOP_ID", "MEASUREMENT_FREE_TEXT", "extracted::IS_POS"
ANY = config.POS_TEXT_ANY_TEST
COLUMNS = [OMOP, TEXT, POS, "DECIDED", "DESC", "COUNT", "Npeople", "NOTES"]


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


def test_values(table):
    assert set(table[POS]) <= {"0", "1", "NA"}
    assert set(table["DECIDED"]) <= {"0", "1"}
    assert (table.loc[table[POS] != "NA", "DECIDED"] == "1").all(), "a 0/1 value is a decision: DECIDED 1"
    assert ((table[OMOP] == ANY) == (table["DESC"] == ANY)).all(), "DESC is '*' exactly on the any-test rows"
    assert table.loc[table[OMOP] != ANY, OMOP].str.fullmatch(r"\d+").all(), "OMOP_ID is '*' or a concept id"
    assert not table[TEXT].str.startswith('"').any(), "a text starting with a quote would be read as quoted"


def test_key_unique(table):
    dup = table[table.duplicated([OMOP, TEXT], keep=False)]
    assert dup.empty, f"duplicate (OMOP_ID, text) keys: {dup[[OMOP, TEXT]].values.tolist()[:5]}"


def test_test_specific_rows_mirror_the_any_test_row(table):
    """The any-test row decides: a test-specific row with the same text carries its value (the test-specific row is
    kept because only a test-specific match sets TEST_OUTCOME_TEXT)."""
    any_test = table[table[OMOP] == ANY].set_index(TEXT)
    on_test = table[(table[OMOP] != ANY) & table[TEXT].isin(any_test.index)]
    for col in (POS, "DECIDED"):
        off = on_test[on_test[col] != on_test[TEXT].map(any_test[col])]
        assert off.empty, f"test rows whose {col} differs from their '*' row: {off[[OMOP, TEXT, col]].values.tolist()[:5]}"


# ---------------------------------------------------------------- the lookup

MOCK_TABLE = [
    (ANY, "NEGAT", "0"),
    (ANY, "+(pos)", "1"),
    ("111", "+(pos)", "1"),
    ("111", "+", "1"),
    ("222", "+", "NA"),      # reviewed, no value: matches nothing
    ("333", "NEGAT", "1"),   # contrived: a test-specific entry wins over the any-test one
    ("444", "pos", "NA"),    # NA on the test: falls back to the any-test entry
    (ANY, "pos", "1"),
]


@pytest.fixture
def mock_table(tmp_path, monkeypatch):
    path = tmp_path / "pos_text_mapping.tsv"
    lines = ["\t".join(COLUMNS)] + ["\t".join([o, t, v, "1", ANY if o == ANY else "x", "10", "10", "NA"])
                                    for o, t, v in MOCK_TABLE]
    path.write_text("\n".join(lines) + "\n")
    monkeypatch.setattr(config, "POS_TEXT_MAP_FILE", path)
    monkeypatch.setattr(reference_data, "_CACHE_DIR", None)
    reference_data.get_pos_text_table.cache_clear()
    yield
    reference_data.get_pos_text_table.cache_clear()


def test_extract_pos(mock_table):
    rows = [  # text, OMOP_ID, expected IS_POS, expected TEST_OUTCOME_TEXT
        ("NEGAT", "999", "0", "NA"),          # any test
        ("NEGAT", "NA", "0", "NA"),           # any test, also on an unmapped test
        ("NEGAT", "333", "1", "NEGAT"),       # test-specific wins, and sets the outcome text
        ("+", "111", "1", "+"),               # test-specific
        ("+", "222", "NA", "NA"),             # reviewed NA: no value
        ("+", "999", "NA", "NA"),             # "+" has no any-test entry
        ("+(pos)", "111", "1", "+(pos)"),     # mirror of the any-test row: outcome text set
        ("+(pos)", "999", "1", "NA"),         # any test: no outcome text
        ("pos", "444", "1", "NA"),            # NA on the test falls back to the any-test entry
        ("unknown", "111", "NA", "NA"),
    ]
    df = pd.DataFrame({
        TEXT: [r[0] for r in rows],
        OMOP: [r[1] for r in rows],
        "extracted::TEST_OUTCOME_TEXT": "NA",
    })
    out = outcome.extract_pos(df)
    assert out[POS].tolist() == [r[2] for r in rows]
    assert out["extracted::TEST_OUTCOME_TEXT"].tolist() == [r[3] for r in rows]


def test_loader_keeps_only_values(mock_table):
    t = reference_data.get_pos_text_table()
    assert set(t) == {"0", "1"}
    assert len(t) == sum(v != "NA" for _, _, v in MOCK_TABLE)

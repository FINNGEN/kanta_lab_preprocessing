import json
from pathlib import Path

from tests import check_golden, run_mocks

# One row per scope of pos_text_mapping.tsv, each using that scope's top entry by COUNT so the
# expected result is very unlikely to change when the table gets curated:
# - any test ("*"): free text "NEGAT" -> IS_POS 0
# - test-specific: "+" on OMOP 3011397 (Hemoglobin [Presence] in Urine by Test strip, reached via
#   the APPROVED u-hb-o mapping in harmonisationTable.tsv) -> IS_POS 1
# plus a control: "+" on an unmapped test must NOT match, since "+" has only test-specific
# entries.
MOCK_MAIN = [
    {
        "FINNGENID": "FAKE_NEGPOS",
        "paikallinentutkimusnimike_koodi": "0001",
        "paikallinentutkimusnimike_selite": "some-test",
    },
    {
        "FINNGENID": "FAKE_PLUS",
        "paikallinentutkimusnimike_koodi": "0002",
        "paikallinentutkimusnimike_selite": "u-hb-o",
    },
    {
        "FINNGENID": "FAKE_PLUS_UNMAPPED",
        "paikallinentutkimusnimike_koodi": "0003",
        "paikallinentutkimusnimike_selite": "some-test",
    },
]
MOCK_FREETEXT = [
    {"FINNGENID": "FAKE_NEGPOS", "tutkimustulosteksti": "NEGAT"},
    {"FINNGENID": "FAKE_PLUS", "tutkimustulosteksti": "+"},
    {"FINNGENID": "FAKE_PLUS_UNMAPPED", "tutkimustulosteksti": "+"},
]
MOCK_PHENO_SEX = [
    {"FINNGENID": "FAKE_NEGPOS", "SEX": "female"},
    {"FINNGENID": "FAKE_PLUS", "SEX": "female"},
    {"FINNGENID": "FAKE_PLUS_UNMAPPED", "SEX": "female"},
]

# FINNGENID -> release fields that must hold, checked before the full golden comparison so a
# failure names the broken lookup instead of just "row N differs".
EXPECTED = {
    "FAKE_NEGPOS": {"OUTCOME_POS_EXTRACTED": 0},
    "FAKE_PLUS": {
        "OMOP_CONCEPT_ID": "3011397",
        "OUTCOME_POS_EXTRACTED": 1,
        "TEST_OUTCOME_TEXT_EXTRACTED": "+",
    },
    "FAKE_PLUS_UNMAPPED": {"OUTCOME_POS_EXTRACTED": None},
}


def test_finngen_qc_e2e(update_goldens, tmp_path):
    """End-to-end test that the negpos and plus-plus free-text lookups set OUTCOME_POS_EXTRACTED"""
    release_json = run_mocks(MOCK_MAIN, MOCK_FREETEXT, MOCK_PHENO_SEX, tmp_path)
    # Targeted checks on the lookup results
    rows_by_id = {row["FINNGENID"]: row for row in json.loads(release_json.read_text(encoding="utf-8"))}
    failures = []
    for finngenid, fields in EXPECTED.items():
        row = rows_by_id.get(finngenid)
        if row is None:
            failures.append(f"  {finngenid}: row missing from release output")
            continue
        for field, expected in fields.items():
            if row.get(field) != expected:
                failures.append(f"  {finngenid}: {field} is {row.get(field)!r}, expected {expected!r}")
    assert not failures, "Pos/neg free-text lookup broken:\n" + "\n".join(failures)

    check_golden(release_json, Path(__file__).parent / "output_GOLDEN.json", update_goldens)

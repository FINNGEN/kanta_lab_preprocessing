from pathlib import Path

from tests import check_golden, run_mocks

MOCK_MAIN = [
    {
        "FINNGENID": "FAKE1",
        "paikallinentutkimusnimike_koodi": "0000",
        "paikallinentutkimusnimike_selite": "some-test",
        "tutkimustulosarvo": "1.2345",
        "tutkimustulosyksikko": "g/l",
        "palvelutuottaja_organisaatio": "28e581d0880ef6ed6c8866b987238267",
    }
]
MOCK_FREETEXT = [
    {
        "FINNGENID": "FAKE1",
        "tutkimustulosteksti": "my_freetext",
        "viitevaliteksti": "4.3-5.7 E12/l",
    }
]
MOCK_PHENO_SEX = [
    {
        "FINNGENID": "FAKE1",
        "SEX": "female",
    }
]


def test_finngen_qc_e2e(update_goldens, tmp_path):
    """End-to-end test running the full pipeline (intake + engine) with mock data"""
    release_json = run_mocks(MOCK_MAIN, MOCK_FREETEXT, MOCK_PHENO_SEX, tmp_path)
    check_golden(release_json, Path(__file__).parent / "output_GOLDEN.json", update_goldens)

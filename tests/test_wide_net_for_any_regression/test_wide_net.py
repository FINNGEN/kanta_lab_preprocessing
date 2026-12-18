from pathlib import Path

from tests import check_golden, gzip_file, run_pipeline


def test_finngen_qc_e2e(update_goldens, tmp_path):
    """End-to-end test running the full pipeline with mock data"""
    here = Path(__file__).parent
    release_json = run_pipeline(gzip_file(here / "input_main.tsv", tmp_path), gzip_file(here / "input_freetext.tsv", tmp_path),
                                here / "input_pheno.tsv", tmp_path)
    check_golden(release_json, here / "output_GOLDEN.json", update_goldens)

"""The privacy scan (python -m kanta.privacy scan): planted traps are found, safe values pass, and every committed table
and published file passes it. Runs in CI, so a count under the threshold can't be committed unnoticed."""
import json

import pandas as pd
import pytest

from kanta import config, privacy

# Committed files with a known finding, each waiting for a decision. strict: the test fails once the file is fixed,
# so the entry is removed then.
KNOWN: dict[str, str] = {}  # file name -> the finding and the fix waiting for a decision


def test_traps_in_a_table_are_found(tmp_path):
    f = tmp_path / "t.tsv"
    pd.DataFrame({
        "TEST_NAME": ["a", "b", "c", "d", "e"],
        "n_subjects": ["2", "5", "BELOW_THRESHOLD", "0", "4"],   # 2 and 4: traps
        "n_records": ["120", "3", "7", "", "50"],                 # 3: trap
        "pct_in": ["1", "2", "3", "4", "1"],                       # a share, not a count
        "NOTES": ["", "3 of 40 rows", "", "38 of 40 rows", "10 of 20 rows"],  # 3 and 40-38=2: traps
    }).to_csv(f, sep="\t", index=False)
    found = privacy.scan_file(f)
    text = "\n".join(found)
    assert "column n_subjects: 2 cell(s)" in text and "(rows 1, 5)" in text
    assert "column n_records: 1 cell(s)" in text and "(rows 2)" in text
    assert "column NOTES: 2 text cell(s)" in text
    assert "pct_in" not in text
    assert len(found) == 3
    for line in found:  # positions only, never the values
        assert "=2" not in line and "'3" not in line


def test_safe_table_passes(tmp_path):
    f = tmp_path / "ok.tsv"
    pd.DataFrame({"n": ["5", "120", "0", "BELOW_THRESHOLD", "NA"], "ratio_n": ["1", "2", "3", "4", "1"],
                  "LOW_LIMIT": ["1", "2", "3", "4", "5"]}).to_csv(f, sep="\t", index=False)
    assert privacy.scan_file(f) == []


def test_traps_in_json_and_pages_are_found(tmp_path):
    j = tmp_path / "d.json"
    j.write_text(json.dumps({"rows": [{"test": "a", "n_people": 3}, {"test": "b", "n_people": 12}],
                             "meta": {"count": 0, "version": 2}}))
    assert privacy.scan_file(j) == [f"{j}: 1 count(s) under 5 at $.rows[0].n_people"]
    h = tmp_path / "p.html"
    h.write_text('<script>\nconst D = [{"name": "x", "n_subjects": 4}, {"name": "y", "n_subjects": 40}];\n'
                 'const W = {width: 3};\n</script>')
    assert privacy.scan_file(h) == [f"{h}: 1 embedded count(s) under 5 (lines 2)"]


def test_unreadable_table_fails_closed(tmp_path):
    f = tmp_path / "bad.tsv.gz"
    f.write_bytes(b"not gzip")
    assert "could not be read" in privacy.scan_file(f)[0]


def test_count_column_names():
    for c in ["n", "N", "n_records", "N_CANDIDATE_SUBJECTS", "Npeople", "COUNT", "cnt", "rows", "n_TEST_OUTCOME",
              "people", "lab_n", "outcome_count"]:
        assert privacy.is_count_column(c), c
    for c in ["ratio_n", "pct_in", "ratio_COUNT", "ratio_Npeople", "TEST_NAME", "LOW_LIMIT", "v_mean", "decile"]:
        assert not privacy.is_count_column(c), c


def test_command_exit_code(tmp_path, capsys):
    (tmp_path / "ok.tsv").write_text("n\n7\n")
    assert privacy.main(["scan", str(tmp_path)]) == 0
    (tmp_path / "bad.tsv").write_text("n\n2\n")
    assert privacy.main(["scan", str(tmp_path)]) == 1
    assert "NOT safe to publish" in capsys.readouterr().out


def _committed_files():
    files = []
    for p in privacy.default_scan_paths():
        files += sorted(f for f in p.rglob("*") if f.is_file() and f.suffix != ".py" and "__pycache__" not in f.parts)
    return files


@pytest.mark.parametrize("path", [
    pytest.param(f, marks=pytest.mark.xfail(reason=KNOWN[f.name], strict=True)) if f.name in KNOWN else f
    for f in _committed_files()
], ids=lambda f: f.name)
def test_committed_file_passes_the_scan(path):
    """published/ and every data/ folder of the package: what is in the public repository."""
    found = privacy.scan_file(path)
    assert not found, "\n".join(found)


# The tables the learners (kanta.learn) write for the engine: each must carry a people count on every row, so the scan
# above checks that every row covers >= MIN_N people (a table without one would pass the scan with nothing checked).
LEARNED = {"abnormality": config.AB_LIMITS_FILE, "coding_system_map": config.CODING_SYSTEM_MAP_FILE,
           "posneg": config.POSNEG_MAP_FILE, "plusplus": config.PLUS_AB_MAP_FILE,
           "ref_text_limits": config.REF_TEXT_LIMITS_FILE}
# Committed before their learner counted people: strict, so the test fails once the table is regenerated and the
# entry is removed then.
NO_PEOPLE_YET: dict[str, str] = {}  # table name -> what to regenerate it with


@pytest.mark.parametrize("name", [
    pytest.param(n, marks=pytest.mark.xfail(reason=NO_PEOPLE_YET[n], strict=True)) if n in NO_PEOPLE_YET else n
    for n in LEARNED])
def test_learned_table_has_people_on_every_row(name):
    df = pd.read_csv(LEARNED[name], sep="\t", dtype=str, keep_default_na=False, quoting=3)
    cols = [c for c in df.columns if privacy.is_count_column(c) and "people" in c.lower()]
    assert cols, f"{LEARNED[name].name}: no people count column"
    per_row = pd.to_numeric(df[cols[0]], errors="coerce")
    assert (per_row >= privacy.MIN_N).all(), f"{LEARNED[name].name}: column {cols[0]} not >= {privacy.MIN_N} on every row"

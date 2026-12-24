"""The privacy scan (python -m kanta.privacy scan): planted traps are found, safe values pass, and every committed table
and published file passes it. Runs in CI, so a count under the threshold can't be committed unnoticed."""
import json

import pandas as pd
import pytest

from kanta import config, privacy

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


PERSONAL = [("Tulos 13.08.26 16:55: negat", "date"), ("voimaan20.5.2019. neg", "date"), ("neg 13082026", "date"),
            ("neg 130826", "date"), ("neg 2026-08-13", "date"), ("neg 13/8/2026", "date"),
            ("Pyynnöt puh 040 000 0000.", "phone number"), ("neg 040-000 0000", "phone number"),
            ("Neg. Maija NNNNN, sairaalamikrobiologi", "name"), ("Neg. (NNNNN Meikäläinen)", "name"),
            ("neg maija@example.fi", "email"), ("010190-123A neg", "personal ID"), ("010105A123B neg", "personal ID"),
            # not personal: masked names, lab codes, titres, ranges, decimals
            ("Neg. NNNNN NNNNN, dos., mikrobiologi", ""), ("LAUSUNTO13324/S-MAT neg", ""), ("1:1000 pos", ""),
            ("0.08-0.92 nmol/l", ""), ("150-360", ""), ("36-45/40-69 v", ""), ("0.12.5 Vaikuttava NNNNN", ""), ("Y1000.00S", "")]


def test_personal_texts_in_python_and_in_duckdb(tmp_path):
    """The same answer from both, and a finding of the scan, which never shows the text."""
    import duckdb
    df = pd.DataFrame(PERSONAL, columns=["free_text", "want"])
    assert [privacy.personal(t) for t in df["free_text"]] == df["want"].tolist()
    got = duckdb.sql(f"select free_text, {privacy.personal_sql('free_text')} from df").fetchall()
    assert dict(got) == dict(PERSONAL)
    df[["free_text"]].to_csv(tmp_path / "t.tsv", sep="\t", index=False)
    df[["free_text"]].rename(columns={"free_text": "ref_text"}).to_csv(tmp_path / "ref.tsv", sep="\t", index=False)
    assert not privacy.scan_file(tmp_path / "ref.tsv")  # the reference ranges: "1.1.2020 alkaen" is fine
    found = "\n".join(privacy.scan_file(tmp_path / "t.tsv"))
    assert "6 text(s) with a date" in found and "2 text(s) with a name" in found and "Maija" not in found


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


@pytest.mark.parametrize("path", _committed_files(), ids=lambda f: f.name)
def test_committed_file_passes_the_scan(path):
    """published/ and every data/ folder of the package: what is in the public repository."""
    found = privacy.scan_file(path)
    assert not found, "\n".join(found)


# The tables the learners (kanta.learn) write for the engine: each must carry a people count on every row, so the scan
# above checks that every row covers >= MIN_N people (a table without one would pass the scan with nothing checked).
LEARNED = {"abnormality": config.AB_LIMITS_FILE,
           "pos_text": config.POS_TEXT_MAP_FILE,
           "ref_text_limits": config.REF_TEXT_LIMITS_FILE}


@pytest.mark.parametrize("name", LEARNED)
def test_learned_table_has_people_on_every_row(name):
    df = pd.read_csv(LEARNED[name], sep="\t", dtype=str, keep_default_na=False, quoting=3)
    cols = [c for c in df.columns if privacy.is_count_column(c) and "people" in c.lower()]
    assert cols, f"{LEARNED[name].name}: no people count column"
    if name == "pos_text":  # NA: a text gone from the last tally, kept until its changed form is decided
        df = df[df[cols[0]] != "NA"]
    per_row = pd.to_numeric(df[cols[0]], errors="coerce")
    assert (per_row >= privacy.MIN_N).all(), f"{LEARNED[name].name}: column {cols[0]} not >= {privacy.MIN_N} on every row"

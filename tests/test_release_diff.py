"""python -m kanta.report.release_diff on two tiny runs: the planted changes are found, and a _RELEASE input (no
post-injection unit) leaves the mapping section out instead of failing."""
import json
import os
import subprocess
import sys

import pandas as pd

from kanta import config


def run_rows(changed: bool) -> pd.DataFrame:
    """12 people x 2 tests. In the new run b-x gets a mapping (was 0) and c-hdl loses its high limit of 0."""
    rows = []
    for i in range(12):
        f = f"FG{i:05d}"
        rows.append(dict(ROWID=2 * i, FINNGENID=f, TEST_NAME_ABBREVIATION="b-x", MEASUREMENT_VALUE="0.4", MEASUREMENT_UNIT="%" if not changed else "ratio",
                         **{"cleaned-post-inj::MEASUREMENT_UNIT": "%", "harmonization_omop::OMOP_ID": "3022096" if changed else "0",
                            "harmonization_omop::MEASUREMENT_UNIT": "%" if changed else "NA",
                            "harmonization_omop::MEASUREMENT_VALUE": "40" if changed else "NA",
                            "harmonization_omop::CONVERSION_FACTOR": "100" if changed else "NA",
                            "REFERENCE_RANGE_LOWER_VALUE": "NA", "REFERENCE_RANGE_UPPER_VALUE": "NA",
                            "REFERENCE_RANGE_SOURCE": "NA"}))
        rows.append(dict(ROWID=2 * i + 1, FINNGENID=f, TEST_NAME_ABBREVIATION="c-hdl", MEASUREMENT_VALUE="1.4", MEASUREMENT_UNIT="mmol/l",
                         **{"cleaned-post-inj::MEASUREMENT_UNIT": "mmol/l", "harmonization_omop::OMOP_ID": "3007070",
                            "harmonization_omop::MEASUREMENT_UNIT": "mmol/L", "harmonization_omop::MEASUREMENT_VALUE": "1.4",
                            "harmonization_omop::CONVERSION_FACTOR": "1",
                            "REFERENCE_RANGE_LOWER_VALUE": "1.0", "REFERENCE_RANGE_UPPER_VALUE": "NA" if changed or i else "0",
                            "REFERENCE_RANGE_SOURCE": "num"}))
    df = pd.DataFrame(rows)
    for c, v in {"QC_PASS": "1", "TEST_OUTCOME": "N", "imputed::TEST_OUTCOME": "N"}.items():
        df[c] = v
    return df


def release_diff(tmp_path, old, new, *extra, returncode=0):
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "MPLCONFIGDIR": str(tmp_path), "KANTA_DATA_ROOT": str(tmp_path)}
    r = subprocess.run([sys.executable, "-m", "kanta.report.release_diff", "--old", str(old), "--new", str(new),
                        "--out", str(tmp_path / "out"), "--threads", "2", "--memory-limit", "1GB", *extra],
                       capture_output=True, text=True, env=env, cwd=tmp_path, timeout=180)
    assert r.returncode == returncode, r.stderr[-3000:]
    return json.loads((tmp_path / "out" / "summary.json").read_text()), (tmp_path / "out" / f"{new.stem.removesuffix('_RELEASE')}_release_diff.html").read_text()


def test_engine_outputs(tmp_path):
    run_rows(False).to_parquet(tmp_path / "old.parquet", index=False)
    run_rows(True).to_parquet(tmp_path / "new.parquet", index=False)
    summary, page = release_diff(tmp_path, tmp_path / "old.parquet", tmp_path / "new.parquet")

    assert summary["overview"]["new"]["people"] == 12
    kinds = {k["change"]: k["pairs"] for k in summary["mapping"]["by_kind"]}
    assert summary["mapping"]["changed"] == 1 and kinds["OMOP concept"] == 1 and kinds["cleaned unit"] == 1
    assert kinds["rows"] == 0 and kinds["failed QC"] == 0
    assert summary["reference"]["zero_high"] == {"old": 1, "new": 0}
    pairs = pd.read_csv(tmp_path / "out" / "pairs.tsv", sep="\t", dtype=str)
    assert pairs[["test", "omop_change"]].values.tolist() == [["b-x", "was 0 (not approved)"]]
    assert page.count("data:image/png;base64,") == 2  # the figures are embedded
    assert all((tmp_path / "out" / f).exists() for f in ("omop_counts.png", "reference_limits.png"))
    assert "not mapped (0)" in page  # b-x's old concept
    assert summary["verdict"]["status"] == "not checked"  # the WDL's call: no --expect, exit 0


def test_verdict_against_the_plan(tmp_path):
    """--expect: b-x's new mapping changes unit, omop, harmonised unit / value and factor, nothing else; a change
    outside the plan exits 1. Both modes see the same fields."""
    run_rows(False).to_parquet(tmp_path / "old.parquet", index=False)
    run_rows(True).to_parquet(tmp_path / "new.parquet", index=False)
    planned = "unit,omop,harmonised_unit,harmonised_value,factor"
    for mode in ("rows", "pairs"):
        summary, _ = release_diff(tmp_path, tmp_path / "old.parquet", tmp_path / "new.parquet", "--mode", mode,
                                  "--expect", planned, "--expect-tests", "b-x")
        v = summary["verdict"]
        assert v["status"] == "ok" and set(v["changed"]) == set(planned.split(",")), (mode, v)
        assert all(c["tests"] == ["b-x"] for c in v["changed"].values())
    summary, _ = release_diff(tmp_path, tmp_path / "old.parquet", tmp_path / "new.parquet", "--expect", "none",
                              returncode=1)
    assert summary["verdict"]["status"] == "unexpected"


def test_release_input_leaves_mapping_out(tmp_path):
    for name, changed in (("old_RELEASE", False), ("new_RELEASE", True)):
        df = run_rows(changed)
        keep = {c: config.OUTPUT_COLUMNS[c][1] for c in df.columns if c in config.OUTPUT_COLUMNS and config.OUTPUT_COLUMNS[c][0]}
        df[list(keep)].rename(columns=keep).to_parquet(tmp_path / f"{name}.parquet", index=False)
    summary, page = release_diff(tmp_path, tmp_path / "old_RELEASE.parquet", tmp_path / "new_RELEASE.parquet")
    assert "mapping" not in summary and "Left out" in page
    assert summary["omop"]["appeared"] == 1  # 3022096 is new; the concept counts still work on the release

"""summaryReference (python -m kanta.report.summaries): a limit's mean is published only when more than --min-subjects
people have it and it is on at least --min-limit-share of the bin's records; a bin with neither mean is left out."""
import os
import subprocess
import sys

import pandas as pd


def people(test, sex, n_people, records, low, high, start):
    return [dict(FINNGENID=f"FG{start + i:05d}", TEST_NAME_ABBREVIATION=test, SEX=sex, EVENT_AGE="50",
                 REFERENCE_RANGE_LOWER_VALUE=low, REFERENCE_RANGE_UPPER_VALUE=high)
            for i in range(n_people) for _ in range(records)]


GROUPS = [  # test, sex, people, records each, low, high
    ("a-onesided", "female", 100, 1, "50", "NA"),   # one-sided ...
    ("a-onesided", "female", 8, 1, "50", "150"),    # ... with a high limit on 8 of 108 records: under 10%
    ("b-fewhigh", "female", 20, 1, "1", "NA"),
    ("b-fewhigh", "female", 3, 10, "1", "2"),       # a high limit on 30 of 50 records, but only 3 people
    ("c-twosided", "female", 30, 1, "3.5", "5.1"),
    ("d-dropbin", "female", 4, 1, "10", "NA"),      # 8 people in the bin, but 4 with each limit: no mean
    ("d-dropbin", "female", 4, 1, "NA", "20"),
    ("d-dropbin", "male", 30, 1, "10", "20"),
]


def test_reference_means(tmp_path):
    rows, start = [], 0
    for g in GROUPS:
        rows += people(*g, start=start)
        start += g[2]
    df = pd.DataFrame(rows)
    for c, v in {"cleaned-post-inj::MEASUREMENT_UNIT": "u", "cleaned-pre-inj::MEASUREMENT_UNIT": "u",
                 "IS_UNIT_EXTRACTED": "0", "MEASUREMENT_VALUE": "5", "IS_VALUE_EXTRACTED": "0", "QC_PASS": "1",
                 "TEST_OUTCOME": "N"}.items():
        df[c] = v
    df.to_parquet(tmp_path / "run.parquet", index=False)

    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "KANTA_DATA_ROOT": str(tmp_path)}
    r = subprocess.run([sys.executable, "-m", "kanta.report.summaries", "--input", str(tmp_path / "run.parquet"),
                        "--out", str(tmp_path / "out"), "--out-cache", str(tmp_path / "cache"), "--threads", "2"],
                       capture_output=True, text=True, env=env, cwd=tmp_path, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]

    out = pd.read_csv(tmp_path / "out" / "summaryReference.tsv", sep="\t", dtype=str, keep_default_na=False)
    got = {(t, b): (lo, hi) for t, b, lo, hi in out[["TEST_NAME", "DEMOGRAPHICS_BIN", "REFERENCE_RANGE_LOW_MEAN",
                                                     "REFERENCE_RANGE_HIGH_MEAN"]].itertuples(index=False)}
    assert got == {
        ("a-onesided", "Adult-Female"): ("50.0", ""),
        ("b-fewhigh", "Adult-Female"): ("1.0", ""),
        ("c-twosided", "Adult-Female"): ("3.5", "5.1"),
        ("d-dropbin", "Adult-Male"): ("10.0", "20.0"),
    }

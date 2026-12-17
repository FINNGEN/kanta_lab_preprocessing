"""kanta.learn.ref_text_limits: the tally for /update-ref, with the people gate on its shares and quantiles (privacy traps)."""
import os
import subprocess
import sys

import pandas as pd

from kanta import privacy
from kanta.learn import ref_text_limits as learner

B = privacy.BELOW


def rows(test, text, people, value, rows_each=1, sex="female", age=40, tag=""):
    return [{"FINNGENID": f"FG{test}{tag}{i}", "TEST_NAME_ABBREVIATION": test, "REFERENCE_RANGE_TEXT": text,
             "REFERENCE_RANGE_GROUP": None, "SEX": sex, "EVENT_AGE": float(age), "MEASUREMENT_VALUE": str(value),
             "extracted::TEST_OUTCOME_TEXT": None}
            for i in range(people) for _ in range(rows_each)]


def test_tally_and_people_gate(tmp_path):
    data = (
        # 3 people below the range: the three value shares are gated together
        rows("b-hb", "117-155", 197, 130, rows_each=6, sex="male") + rows("b-hb", "117-155", 3, 100, rows_each=6, tag="lo")
        # >= 5 people on every side: shares shown
        + rows("p-krea", "50-90", 20, 40, rows_each=10, tag="lo") + rows("p-krea", "50-90", 60, 70, rows_each=10)
        + rows("p-krea", "50-90", 20, 100, rows_each=10, sex="male", tag="hi")
        # 4 men on a women's text: pct_f gated
        + rows("x-f", "naiset 10-20", 60, 15) + rows("x-f", "naiset 10-20", 4, 15, sex="male", tag="m")
        # 3 children on an adults' text: pct_age_in gated
        + rows("x-a", "1-5 aikuiset", 50, 3) + rows("x-a", "1-5 aikuiset", 3, 3, age=10, tag="c")
        # 1000 rows from 10 people: quantiles gated
        + rows("x-q", "3-7", 10, 5, rows_each=100)
        # 3 people behind 30 rows: the pair is left out
        + rows("x-s", "1-2", 3, 1.5, rows_each=10)
    )
    src = tmp_path / "run.parquet"
    pd.DataFrame(data).to_parquet(src)
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
    subprocess.run([sys.executable, "-m", "kanta.learn.ref_text_limits", "--input", str(src), "--out", str(tmp_path),
                    "--tmp", str(tmp_path / "tmp"), "--min-n", "20", "--threads", "1"], check=True, env=env)

    t = pd.read_csv(tmp_path / "ref_text_tally.tsv", sep="\t", dtype=str, keep_default_na=False, quoting=3)
    assert list(t.columns) == learner.TALLY_COLS
    t = t.set_index(["test_name", "ref_text"])
    assert set(t.index) == {("b-hb", "117-155"), ("p-krea", "50-90"), ("x-f", "naiset 10-20"),
                            ("x-a", "1-5 aikuiset"), ("x-q", "3-7")}  # x-s: 3 people, left out

    hb = t.loc[("b-hb", "117-155")]
    assert (hb.pct_below, hb.pct_in, hb.pct_above) == (B, B, B)
    krea = t.loc[("p-krea", "50-90")]
    assert (krea.pct_below, krea.pct_in, krea.pct_above) == ("20", "60", "20")
    assert krea.pct_f == "80" and krea.v_p50 == "70.0" and krea.value_check == "value_ok"

    f = t.loc[("x-f", "naiset 10-20")]
    assert f.sex_text == "F" and f.pct_f == B
    a = t.loc[("x-a", "1-5 aikuiset")]
    assert a.age_lo != "" and a.pct_age_in == B
    q = t.loc[("x-q", "3-7")]
    assert {q[c] for c in ["v_p05", "v_p25", "v_p50", "v_p75", "v_p95", "med_in", "age_p05", "age_p50", "age_p95"]} == {B}
    assert q.pct_in == "100"  # 10 people inside, nobody outside: a share is fine

    assert privacy.scan_file(tmp_path / "ref_text_tally.tsv") == []


def test_columns_resolve_in_a_release_file():
    """Every input column the learner reads is found under its release name too (outcome: TEST_OUTCOME_TEXT_EXTRACTED)."""
    from kanta import config
    from kanta.runs import input_column

    released = {spec[1] for spec in config.OUTPUT_COLUMNS.values() if spec[0]}
    assert {short: input_column(released, col) for short, col in learner.COLUMNS.items()}["outcome"] == \
        "TEST_OUTCOME_TEXT_EXTRACTED"
    assert all(input_column(released, col) for col in learner.COLUMNS.values())

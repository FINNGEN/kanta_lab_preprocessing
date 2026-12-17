"""python -m kanta.report.summaries. summaryReference: per side (low, high) of a test x unit x bin, the median limit over
the side's records with the side's records and people, published only when more than --min-subjects people have that
limit and it is on at least --min-limit-share of the bin's records; each side masked against summaryTest on its own.
summaryPosNeg: POS / NEG / BELOW / ABOVE readings of the free text, the same on every test, masked like summaryOutcomes.
Privacy traps: sides and categories of 2-4 people, and leftovers of 2 and 3 people, must never show."""
import os
import shutil
import subprocess
import sys

import pandas as pd

from kanta import config
from kanta.refs import lock
from kanta.report import summaries_check


def people(test, sex, n_people, records, low, high, start, age="50", outcome="N"):
    return [dict(FINNGENID=f"FG{start + i:05d}", TEST_NAME_ABBREVIATION=test, SEX=sex, EVENT_AGE=age,
                 REFERENCE_RANGE_LOWER_VALUE=low, REFERENCE_RANGE_UPPER_VALUE=high, TEST_OUTCOME=outcome)
            for i in range(n_people) for _ in range(records)]


GROUPS = [  # test, sex, people, records each, low, high[, age]
    ("a-onesided", "female", 100, 1, "50", "NA"),   # one-sided ...
    ("a-onesided", "female", 8, 1, "50", "150"),    # ... with a high limit on 8 of 108 records: under 10%, noise
    ("b-fewhigh", "female", 20, 1, "1", "NA"),
    ("b-fewhigh", "female", 3, 10, "1", "2"),       # a high limit on 30 of 50 records, but only 3 people
    ("c-twosided", "female", 30, 1, "3.5", "5.1"),
    ("d-dropbin", "female", 4, 1, "10", "NA"),      # 8 people in the bin, but 4 with each limit: no side
    ("d-dropbin", "female", 4, 1, "NA", "20"),
    ("d-dropbin", "male", 30, 1, "10", "20"),
    ("e-median", "female", 10, 1, "NA", "10"),      # 10 records at 10, 30 at 20: median 20 (mean 17.5, people 10)
    ("e-median", "female", 6, 5, "NA", "20"),
    ("f-round", "female", 8, 1, "0.002087", "3.753"),   # -> 0.0021 and 3.75
    ("f-round", "male", 8, 1, "0.0954", "123.456"),     # -> 0.095 and 123.46
    ("g-maskside", "female", 30, 1, "1", "2"),
    ("g-maskside", "female", 3, 1, "NA", "2"),      # 3 people with no low limit: summaryTest - low side = 3 people
    ("h-twobins", "female", 30, 1, "1", "2"),
    ("h-twobins", "male", 40, 1, "1", "2"),
    ("h-twobins", "male", 2, 1, "1", "2", "10"),    # 2 boys: Minor-Male too small, and the leftover of both sides
    ("i-outcome", "female", 30, 1, "NA", "NA"),     # summaryOutcomes: 30 people N ...
    ("i-outcome", "female", 3, 1, "NA", "NA", "50", "NA"),   # ... and 3 with no outcome: N is masked
]

# (test, bin): (low median, n_records_low, n_subjects_low, high median, n_records_high, n_subjects_high)
EXPECTED = {
    ("a-onesided", "Adult-Female"): ("50.0", "108", "108", "", "", ""),
    ("b-fewhigh", "Adult-Female"): ("1.0", "50", "23", "", "", ""),
    ("c-twosided", "Adult-Female"): ("3.5", "30", "30", "5.1", "30", "30"),
    ("d-dropbin", "Adult-Male"): ("10.0", "30", "30", "20.0", "30", "30"),
    ("e-median", "Adult-Female"): ("", "", "", "20.0", "40", "16"),
    ("f-round", "Adult-Female"): ("0.0021", "8", "8", "3.75", "8", "8"),
    ("f-round", "Adult-Male"): ("0.095", "8", "8", "123.46", "8", "8"),
    # the low side alone is masked (its leftover is the 3 people without a low limit); the high side stays
    ("g-maskside", "Adult-Female"): ("", "", "", "2.0", "33", "33"),
    # both sides of the smaller bin (women) are masked to cover the 2 boys: the row goes
    ("h-twobins", "Adult-Male"): ("1.0", "40", "40", "2.0", "40", "40"),
}
COLS = ["REFERENCE_RANGE_LOW_MEDIAN", "n_records_low", "n_subjects_low",
        "REFERENCE_RANGE_HIGH_MEDIAN", "n_records_high", "n_subjects_high"]


def run_summaries(tmp_path, df):
    """Write df (with the other input columns filled in) as an engine run, with its log, and run the summaries on it."""
    for c, v in {"cleaned-post-inj::MEASUREMENT_UNIT": "u", "cleaned-pre-inj::MEASUREMENT_UNIT": "u", "SEX": "female",
                 "EVENT_AGE": "50", "REFERENCE_RANGE_LOWER_VALUE": "NA", "REFERENCE_RANGE_UPPER_VALUE": "NA",
                 "TEST_OUTCOME": "N", "IS_UNIT_EXTRACTED": "0", "IS_VALUE_EXTRACTED": "0", "QC_PASS": "1"}.items():
        if c not in df:
            df[c] = v
    df.to_parquet(tmp_path / "run.parquet", index=False)
    # the engine's log next to its output, naming the injection results and the tables it used (as kanta.engine logs them)
    sha = lock.read_lock()["injection"]["sha256"]
    (tmp_path / "run.log").write_text(
        f"... INFO - META table  engine/data/pos_text_mapping.tsv sha256 {lock.sha256(config.POS_TEXT_MAP_FILE)}\n"
        f"... Reference injection: pinned snapshot engine/data/injection_results.tsv, sha256 {sha[:12]} (no download; ...)\n")

    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "KANTA_DATA_ROOT": str(tmp_path)}
    r = subprocess.run([sys.executable, "-m", "kanta.report.summaries", "--input", str(tmp_path / "run.parquet"),
                        "--out", str(tmp_path / "out"), "--out-cache", str(tmp_path / "cache"), "--threads", "2",
                        "--run-name", "run_2026_01_01"],
                       capture_output=True, text=True, env=env, cwd=tmp_path, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
    assert "Privacy check: OK, no problems" in r.stdout, r.stdout[-3000:]


def test_reference_medians(tmp_path):
    rows, start = [], 0
    for g in GROUPS:
        rows += people(*g[:6], start, *g[6:])
        start += g[2]
    df = pd.DataFrame(rows)
    for c, v in {"MEASUREMENT_VALUE": "5", "MEASUREMENT_FREE_TEXT": "NA", "extracted::TEST_OUTCOME_TEXT": "NA"}.items():
        df[c] = v
    run_summaries(tmp_path, df)

    out = pd.read_csv(tmp_path / "out" / "summaryReference.tsv", sep="\t", dtype=str, keep_default_na=False)
    assert list(out.columns) == ["TEST_NAME", "MEASUREMENT_UNIT", "DEMOGRAPHICS_BIN", *COLS]
    got = {(row[0], row[2]): tuple(row[3:]) for row in out.itertuples(index=False)}
    assert got == EXPECTED

    # no published people count of 5 or fewer, in any table (the 2-4 person groups above stay hidden)
    for f in (tmp_path / "out").glob("summary*.tsv"):
        t = pd.read_csv(f, sep="\t", dtype=str, keep_default_na=False)
        for c in (c for c in t.columns if c.startswith("n_subjects")):
            small = pd.to_numeric(t[c], errors="coerce").le(5)
            assert not small.any(), (f.name, c, t[small])

    # the cached unmasked table keeps what masking took out (g's low side, h's women), never exported
    raw = pd.read_csv(tmp_path / "cache" / "summaryReference_unmasked.tsv", sep="\t", dtype=str, keep_default_na=False)
    assert {("g-maskside", "Adult-Female"), ("h-twobins", "Adult-Female")} <= set(zip(raw.TEST_NAME, raw.DEMOGRAPHICS_BIN))

    # upstreamSettings.yaml: the thresholds of these tables and the injection's, from the refs lock
    settings = (tmp_path / "out" / "upstreamSettings.yaml").read_text()
    inj = lock.read_lock()["injection"]
    for line in ("source_run: \"run_2026_01_01\"", "n_subjects_summary_threshold: 5", "n_subjects_values_threshold: 60",
                 "reference_min_limit_share: 0.1", "reference_adult_age: 18", "reference_statistic: median",
                 f"results_sha256: \"{inj['sha256']}\"", "matches_engine_run_log: true"):
        assert line in settings, (line, settings)
    min_count = lock.parse_settings(inj["settings"]).get("min_count")
    assert f"n_records_unit_injection_threshold: {min_count or 'null'}" in settings

    # summaryOutcomes: i's only category is masked (its 3 people without an outcome); the others keep theirs
    outc = pd.read_csv(tmp_path / "out" / "summaryOutcomes.tsv", sep="\t", dtype=str, keep_default_na=False)
    assert "i-outcome" not in set(outc.TEST_NAME) and "c-twosided" in set(outc.TEST_NAME)

    # the check fails on the unmasked tables: g's low side, h's women (low and high), i's N
    bad = tmp_path / "unmasked"
    shutil.copytree(tmp_path / "out", bad)
    for t in ("Reference", "Outcomes"):
        shutil.copy(tmp_path / "cache" / f"summary{t}_unmasked.tsv", bad / f"summary{t}.tsv")
    assert summaries_check.check(tmp_path / "run.parquet", bad, tmp_path / "cache2", threads=2, log=lambda m: None) == 4


POSNEG = [  # test, people, MEASUREMENT_VALUE, MEASUREMENT_FREE_TEXT, extracted::TEST_OUTCOME_TEXT
    ("p-kinds", 20, "NA", "NEGAT", "NA"),     # any-test negative
    ("p-kinds", 10, "NA", "+", "NA"),         # test-specific, decided positive on every OMOP_ID
    ("p-kinds", 8, "2", "2+*", "NA"),         # the same, next to a number: still POS
    ("p-kinds", 9, "NA", "<3", "<3"),         # no number, "<x": BELOW
    ("p-kinds", 7, "NA", "ALLE 2000", ">2000"),   # ABOVE (whatever the text: the engine's parse decides)
    ("p-kinds", 12, "NA", "+/-", "NA"),       # decided NA everywhere: not counted
    ("p-kinds", 15, "5", "NA", "NA"),         # a plain number: not counted
    ("q-number", 10, "4", "<5", "<5"),        # "<x" next to a number: not counted
    ("q-number", 10, "NA", "negat", "NA"),
    ("r-trap", 30, "NA", "NEGAT", "NA"),      # POS of 3 people hidden, its leftover too small: NEG goes too
    ("r-trap", 3, "NA", "POSIT", "NA"),
    ("s-trap", 20, "NA", "NEGAT", "NA"),      # ABOVE of 2 hidden: the smaller of NEG / BELOW (NEG) goes too
    ("s-trap", 25, "NA", "<3", "<3"),
    ("s-trap", 2, "NA", ">9", ">9"),
    ("t-undecided", 10, "NA", "+1", "NA"),    # only undecided test-specific entries: not counted
    ("t-undecided", 10, "NA", "NEGAT", "NA"),
]
# (test, POS_NEG): (n_POS_NEG, n_subjects)
EXPECTED_POSNEG = {
    ("p-kinds", "NEG"): ("20", "20"), ("p-kinds", "POS"): ("18", "18"), ("p-kinds", "BELOW"): ("9", "9"),
    ("p-kinds", "ABOVE"): ("7", "7"), ("q-number", "NEG"): ("10", "10"), ("s-trap", "BELOW"): ("25", "25"),
    ("t-undecided", "NEG"): ("10", "10"),
}


def test_posneg(tmp_path):
    rows, start = [], 0
    for test, n, value, text, otext in POSNEG:
        rows += [{"FINNGENID": f"FG{start + i:05d}", "TEST_NAME_ABBREVIATION": test, "MEASUREMENT_VALUE": value,
                  "MEASUREMENT_FREE_TEXT": text, "extracted::TEST_OUTCOME_TEXT": otext} for i in range(n)]
        start += n
    run_summaries(tmp_path, pd.DataFrame(rows))

    out = pd.read_csv(tmp_path / "out" / "summaryPosNeg.tsv", sep="\t", dtype=str, keep_default_na=False)
    assert list(out.columns) == ["TEST_NAME", "MEASUREMENT_UNIT", "POS_NEG", "n_POS_NEG", "n_subjects"]
    assert {(t, c): (n, p) for t, _, c, n, p in out.itertuples(index=False)} == EXPECTED_POSNEG

    settings = (tmp_path / "out" / "upstreamSettings.yaml").read_text()
    for line in (f"  sha256: \"{lock.sha256(config.POS_TEXT_MAP_FILE)}\"", "summaryPosNeg, summaryReference]"):
        assert line in settings, (line, settings)
    assert settings.split("pos_neg_table:")[1].split("\n")[2].strip().startswith("matches_engine_run_log: true")

    # the check fails on the unmasked table: r-trap's NEG and s-trap's NEG leave 3 and 2 people
    bad = tmp_path / "unmasked"
    shutil.copytree(tmp_path / "out", bad)
    shutil.copy(tmp_path / "cache" / "summaryPosNeg_unmasked.tsv", bad / "summaryPosNeg.tsv")
    assert summaries_check.check(tmp_path / "run.parquet", bad, tmp_path / "cache2", threads=2, log=lambda m: None) == 2

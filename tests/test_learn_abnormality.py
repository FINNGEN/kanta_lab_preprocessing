"""kanta.learn.abnormality's people gates: a concept needs >= MIN_N people, and a limit >= MIN_N people at or beyond
it (every row counted, labelled or not; rows without a person count as nobody). Toy concepts with planted traps."""
import argparse

import pandas as pd
import pytest

from kanta import privacy
from kanta.learn import abnormality as ab

ARGS = argparse.Namespace(min_count=1, test=False, max_walk=0.5, thresholds=[0.95], percentile=5)
LOW = ['A', 'AA', 'L', 'LL']


def concept(tail, n_normal=40):
    """tail: (person, value, label) rows at the bottom; then N rows from 40 other people (values 10, 10.1, ...)."""
    rows = list(tail) + [(1000 + i, 10 + i * 0.1, "N") for i in range(n_normal)]
    return pd.DataFrame(rows, columns=["pid", "value", "abnorm"])


def low(g):
    r = ab.process_group("x", g.copy(), ARGS)
    return None if r is None else (r["LOW_EST"][0.95], r["LOW_PEOPLE"][0.95])


def test_six_people_in_the_tail_keep_the_limit():
    assert low(concept([(i, 1 + i * 0.5, "L") for i in range(6)])) == ("3.5", 6)


def test_five_labels_from_two_people_are_not_enough():
    g = concept([(1, 1.0, "L"), (1, 1.2, "L"), (1, 1.5, "L"), (2, 2.0, "L"), (2, 2.2, "L")])
    assert low(g) == (ab.BELOW, None)


def test_unlabelled_people_below_the_limit_count():
    g = concept([(11, 0.5, "NA"), (12, 0.6, "NA"), (13, 0.7, "NA"), (1, 1.0, "L"), (2, 1.5, "L"), (3, 2.0, "L")])
    assert low(g) == ("2.0", 6)


def test_rows_without_a_person_count_as_nobody():
    g = concept([(-1, 0.5, "L"), (-1, 0.6, "L"), (-1, 0.7, "L"), (1, 1.0, "L"), (2, 1.5, "L"), (3, 2.0, "L")])
    assert low(g) == (ab.BELOW, None)


def test_labels_across_the_concept_do_not_cover_a_thin_tail():
    """Many people with L labels in the concept, but the walk stops on two people's values."""
    rows = [(1, 0.5, "L"), (1, 0.6, "L")] + [(100 + i, 1.0 + i * 0.1, "L" if i % 3 == 0 else "N") for i in range(60)]
    g = pd.DataFrame(rows, columns=["pid", "value", "abnorm"])
    assert g.loc[g.abnorm.isin(LOW), "pid"].nunique() >= privacy.MIN_N
    assert low(g) == (ab.BELOW, None)


def test_concept_under_the_threshold_is_dropped():
    g = pd.DataFrame([(1, 1, "L"), (2, 5, "N"), (3, 6, "N"), (4, 9, "H")] * 3, columns=["pid", "value", "abnorm"])
    assert ab.process_group("x", g, ARGS) is None


def test_table_passes_the_privacy_scan(tmp_path, monkeypatch):
    """End to end on a parquet: the table carries people / low_people / high_people, every listed count is
    >= MIN_N, the planted traps are gone, and the privacy scan passes."""
    rows = []
    add = lambda c, fid, v, lab: rows.append((c, v, lab, fid, 1))  # noqa: E731
    for i in range(200):  # concept 1: a clear low tail of 8 people and a high tail of 2 people (a trap)
        add(1, f"N{i}", 50 + (i % 50) * 0.1, "N")
    for i in range(8):
        add(1, f"L{i}", 10 + i, "L")
    for _ in range(6):
        add(1, "H0", 99, "H")
        add(1, "H1", 98, "H")
    for i in range(4):  # concept 2: 4 people only (a trap): dropped
        add(2, f"P{i}", 1 + i, "L")
    path = tmp_path / "release.parquet"
    pd.DataFrame(rows, columns=["OMOP_CONCEPT_ID", "MEASUREMENT_VALUE_HARMONIZED", "TEST_OUTCOME", "FINNGENID",
                                "QC_PASS"]).to_parquet(path)
    monkeypatch.chdir(tmp_path)
    table = tmp_path / "table.tsv"
    ab.main(argparse.Namespace(parquet_file=str(path), ab_table=str(table), ab_ranges=str(tmp_path / "ranges.txt"),
                               min_count=5, percentile=5, max_walk=0.5, batch_size=10, thresholds=[0.9, 0.95, 0.99],
                               map=None, test=False, workers=2))
    t = pd.read_csv(table, sep="\t", dtype=str, keep_default_na=False)
    assert list(t["ID"]) == ["1"]
    assert t.loc[0, "LOW_LIMIT"] != "-inf" and int(t.loc[0, "low_people"]) >= privacy.MIN_N
    assert t.loc[0, "HIGH_LIMIT"] == "inf" and t.loc[0, "high_people"] == ""
    ranges = pd.read_csv(tmp_path / "ranges.txt", sep="\t", dtype=str, keep_default_na=False)
    assert ranges.loc[0, "UPPER_0.95"] == privacy.BELOW  # gated by people, not "no limit found"
    assert all(privacy.is_count_column(c) for c in ["people", "low_people", "high_people"])
    assert privacy.scan_file(table) == []

"""kanta.learn.posneg: the tally keyed like pos_text_mapping.tsv (the text alone), with the people gate (privacy traps)."""
import csv

import pandas as pd
import polars as pl

from kanta import privacy
from kanta.learn import posneg


def engine_rows(text, test, people, rows_each=1, tag="", with_id=True):
    return [{"FINNGENID": f"FG{tag}{i}" if with_id else None, "MEASUREMENT_FREE_TEXT": text,
             "TEST_NAME_ABBREVIATION": test}
            for i in range(people) for _ in range(rows_each)]


def test_tally_keys_and_people_gate(tmp_path, capsys):
    rows = (
        engine_rows("NEGAT", "u-prot", 12) + engine_rows("NEGAT", "s-hiv", 8, tag="b")   # two tests: 20 people
        + engine_rows("pos trap", "u-prot", 3, rows_each=50)                    # trap: 150 rows, 3 people
        + engine_rows("+", "u-hb", 10, rows_each=2) + engine_rows("+", "u-prot", 4, tag="b")  # trap: 4 people on u-prot
        + engine_rows("posit", "a", 3) + engine_rows("posit", "b", 3, tag="b")  # 6 people, only over its tests together
        + engine_rows("+(pos)", "u-hb", 9)                                      # both pos and "+": one row, counted once
        + engine_rows("neg", "a", 6) + engine_rows("neg", "b", 6)               # the same 6 people on two tests
        + engine_rows("negat", "a", 10, with_id=False) + engine_rows("negat", "a", 2)  # trap: rows without a person
        + engine_rows("Neg.", None, 7)                                          # no test name
        + engine_rows("neg\nx", "a", 10)                                        # newline: can't be a key
        + engine_rows("Tulos 13.08.26 16:55: negat", "a", 30) + engine_rows("neg, puh 040 000 0000", "a", 30)  # personal
        + engine_rows("ks. lausunto", "a", 30)                                  # no pos, neg or "+"
        + [r for i in range(6) for r in engine_rows("++", f"t{i}", 10 - i)]     # 6 tests: the 5 with most rows named
    )
    src = tmp_path / "run.parquet"
    pl.DataFrame(rows).write_parquet(src)
    posneg.main([str(src), "--out", str(tmp_path)])

    out = pd.read_csv(tmp_path / posneg.OUT_NAME, sep="\t", dtype=str, keep_default_na=False,
                      quoting=csv.QUOTE_NONE)
    assert list(out.columns) == ["MEASUREMENT_FREE_TEXT", "TESTS", "COUNT", "Npeople"]
    assert {r[0]: tuple(r[1:]) for r in out.itertuples(index=False, name=None)} == {
        "NEGAT": ("u-prot; s-hiv", "20", "20"),
        "+": ("u-hb", "24", "14"),
        "posit": ("NA", "6", "6"),
        "+(pos)": ("u-hb", "9", "9"),
        "neg": ("a; b", "12", "6"),
        "Neg.": ("NA", "7", "7"),
        "++": ("t0; t1; t2; t3; t4", "45", "10"),
    }
    assert out["COUNT"].astype(int).is_monotonic_decreasing
    assert not privacy.scan_file(tmp_path / posneg.OUT_NAME)
    log = capsys.readouterr().out
    assert all(f"1 text(s) left out: {why}" in log for why in ("tab", "date", "phone number"))

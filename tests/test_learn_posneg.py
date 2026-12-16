"""kanta.learn.posneg: the tally keyed like pos_text_mapping.tsv, with the people gate (privacy traps)."""
import csv

import pandas as pd
import polars as pl

from kanta import config, privacy
from kanta.learn import posneg

ANY = config.POS_TEXT_ANY_TEST
HB = "3011397"     # Hemoglobin [Presence] in Urine by Test strip
PROT = "3014051"


def engine_rows(text, omop, people, rows_each=1, tag="", with_id=True):
    return [{"FINNGENID": f"FG{tag}{text}{i}" if with_id else None, "MEASUREMENT_FREE_TEXT": text,
             "harmonization_omop::OMOP_ID": omop, "extracted::IS_POS": "NA"}
            for i in range(people) for _ in range(rows_each)]


def test_tally_keys_and_people_gate(tmp_path):
    rows = (
        engine_rows("NEGAT", HB, 12) + engine_rows("NEGAT", "NA", 8, tag="b")    # any test, over all tests: 20
        + engine_rows("pos trap", PROT, 3, rows_each=50)                         # trap: 150 rows, 3 people
        + engine_rows("+", HB, 10) + engine_rows("+", PROT, 4, tag="b")          # trap: 4 people on PROT
        + engine_rows("++", "NA", 30) + engine_rows("++", "0", 30, tag="z")      # no concept
        + engine_rows("neg", HB, 10, with_id=False) + engine_rows("neg", HB, 2)  # trap: rows without a person
        + engine_rows("+(pos)", HB, 5) + engine_rows("+(pos)", PROT, 3, tag="b") # any test 8; trap on PROT
        + engine_rows("neg\nx", HB, 10)                                          # newline: can't be a key
    )
    src = tmp_path / "run.parquet"
    pl.DataFrame(rows).write_parquet(src)
    posneg.main([str(src), "--out", str(tmp_path)])

    out = pd.read_csv(tmp_path / posneg.OUT_NAME, sep="\t", dtype=str, keep_default_na=False,
                      quoting=csv.QUOTE_NONE)
    assert list(out.columns) == posneg.COLUMNS
    got = {(r[posneg.OMOP], r[posneg.TEXT]): (r["COUNT"], r["Npeople"]) for _, r in out.iterrows()}
    assert got == {
        (ANY, "NEGAT"): ("20", "20"),
        (HB, "+"): ("10", "10"),
        (ANY, "+(pos)"): ("8", "8"),
        (HB, "+(pos)"): ("5", "5"),
    }
    assert (out.loc[out[posneg.OMOP] == ANY, "DESC"] == ANY).all()
    assert out.loc[out[posneg.OMOP] == HB, "DESC"].str.contains("Hemoglobin").all()
    assert (pd.to_numeric(out["Npeople"]) >= privacy.MIN_N).all()

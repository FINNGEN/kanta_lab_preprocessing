""".claude/skills/_shared/review.py, the runner of the review skills (/update-posneg, /update-ref), on copies of the
tables and made-up tallies in tmp_path: the write step rebuilds each committed table byte for byte, applies answers,
refuses to lose rows; passes; status and commit on a throwaway git repository."""
import argparse
import contextlib
import csv
import importlib.util
import io
import subprocess
import sys

import pandas as pd
import pytest

from kanta import config
from kanta.learn import ref_text_limits

SKILLS = config.REPO_DIR / ".claude" / "skills"
RUNNER = SKILLS / "_shared" / "review.py"
SPECS = {"posneg": SKILLS / "update-posneg" / "spec.py", "ref": SKILLS / "update-ref" / "spec.py"}


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


review = load(RUNNER, "review_runner")


def run(spec, tmp_path, *args, stdin="", process=False):
    """The runner on tmp copies: --table tmp_path/table.tsv, --tally tmp_path/tally.tsv, --work tmp_path/work. In this
    process (a new one takes a second to start), or as the skill runs it with process=True."""
    argv = [str(RUNNER), "--spec", str(SPECS[spec]), "--table", str(tmp_path / "table.tsv"),
            "--tally", str(tmp_path / "tally.tsv"), "--work", str(tmp_path / "work"), *args]
    if process:
        return subprocess.run([sys.executable, *argv], input=stdin, capture_output=True, text=True,
                              env={"PYTHONDONTWRITEBYTECODE": "1", "PATH": "/usr/bin:/bin"})
    out, code, err = io.StringIO(), 0, ""
    with pytest.MonkeyPatch.context() as mp, contextlib.redirect_stdout(out):
        mp.setattr(sys, "argv", argv)
        mp.setattr(sys, "stdin", io.StringIO(stdin))
        try:
            review.main()
        except SystemExit as e:
            code, err = (1, e.code) if isinstance(e.code, str) else (e.code or 0, "")
    return subprocess.CompletedProcess(argv, code, out.getvalue(), err)


def read_tsv(path, escapechar=None):
    return pd.read_csv(path, sep="\t", dtype=str, keep_default_na=False, quoting=csv.QUOTE_NONE, escapechar=escapechar)


def write_tsv(df, path, escapechar=None):
    df.to_csv(path, sep="\t", index=False, quoting=csv.QUOTE_NONE, escapechar=escapechar, lineterminator="\n")


def own_tally(spec, tmp_path):
    """The committed table copied to table.tsv, and a tally made of its own counts (and parse) as tally.tsv."""
    if spec == "posneg":
        table = read_tsv(config.POS_TEXT_MAP_FILE)
        tally = table.loc[table["COUNT"] != "NA", ["MEASUREMENT_FREE_TEXT", "TESTS", "COUNT", "Npeople"]]
        esc = None
        src = config.POS_TEXT_MAP_FILE
    else:
        table = read_tsv(config.REF_TEXT_LIMITS_FILE, "\\")
        tally = table.reindex(columns=ref_text_limits.TALLY_COLS, fill_value="")
        esc, src = "\\", config.REF_TEXT_LIMITS_FILE
    (tmp_path / "table.tsv").write_bytes(src.read_bytes())
    write_tsv(tally, tmp_path / "tally.tsv", esc)
    return src


@pytest.mark.parametrize("spec", ["posneg", "ref"])
def test_write_rebuilds_the_committed_table_byte_for_byte(spec, tmp_path):
    src = own_tally(spec, tmp_path)
    done = run(spec, tmp_path, "--write", process=True)
    assert done.returncode == 0, done.stderr
    assert (tmp_path / "table.tsv").read_bytes() == src.read_bytes()
    assert not list(tmp_path.glob(".*.writing"))


# --- posneg on a made-up table ----------------------------------------------------------------------------------------

POS_COLS = ["MEASUREMENT_FREE_TEXT", "extracted::IS_POS", "DECIDED", "TESTS", "COUNT", "Npeople", "NOTES"]
TALLY_COLS = ["MEASUREMENT_FREE_TEXT", "TESTS", "COUNT", "Npeople"]
BULK = ("NEGAT", "0", "1", "u-prot", "9000", "800", "NA")  # most of the rows, as in the real table


@pytest.fixture(autouse=True)
def any_count(monkeypatch, request):
    """The made-up tables have small counts: no floor, but for the committed table and the floor's own test."""
    if "byte_for_byte" not in request.node.name:
        monkeypatch.setattr(config, "POS_TEXT_MIN_RECORDS", 1)


def posneg_files(folder, table, tally):
    """table: (text, IS_POS, DECIDED, count[, notes]); tally: (text, count). BULK is in both."""
    rows = [BULK] + [(t, v, dec, "u-prot", n, "NA" if n == "NA" else "8", (*note, "NA")[0]) for t, v, dec, n, *note in table]
    write_tsv(pd.DataFrame(rows, columns=POS_COLS), folder / "table.tsv")
    write_tsv(pd.DataFrame([("NEGAT", "s-hiv", "9500", "850")] + [(t, "s-hiv", n, "9") for t, n in tally],
                           columns=TALLY_COLS), folder / "tally.tsv")


def posneg_table(folder):
    """text -> (IS_POS, DECIDED, COUNT)"""
    got = read_tsv(folder / "table.tsv")
    return {t: (v, d, n) for t, v, d, n in got[["MEASUREMENT_FREE_TEXT", "extracted::IS_POS", "DECIDED", "COUNT"]].values}


def ok(tmp_path, *args, **kw):
    done = run("posneg", tmp_path, *args, **kw)
    assert done.returncode == 0, done.stderr
    return done.stdout


def test_write_merges_the_tally_with_the_decisions(tmp_path):
    """Counts and tests from the tally, decisions and notes from the table; every tally text gets a row."""
    posneg_files(tmp_path, [("pos?", "NA", "1", "50", "a question"), ("+", "NA", "0", "30"), ("HLA pos", "NA", "0", "9")],
                 [("pos?", "60"), ("+", "300"), ("3+", "200")])
    assert "+" in ok(tmp_path, "--next", "text")
    ok(tmp_path, "--decide", "1=1", "--note", "1", "urine strips")
    assert "3+" in ok(tmp_path, "--next", "text")  # new and undecided before: the same loop, most rows first
    ok(tmp_path, "--decide", "1=pass")
    assert "nothing left" in ok(tmp_path, "--next", "text")
    ok(tmp_path, "--write")
    assert posneg_table(tmp_path) == {"NEGAT": ("0", "1", "9500"), "+": ("1", "1", "300"), "3+": ("NA", "0", "200"),
                                      "pos?": ("NA", "1", "60")}  # HLA pos: gone, undecided
    got = read_tsv(tmp_path / "table.tsv").set_index("MEASUREMENT_FREE_TEXT")
    assert got["NOTES"].to_dict() == {"NEGAT": "NA", "+": "urine strips", "3+": "NA", "pos?": "a question"}
    assert got.loc["NEGAT", ["TESTS", "Npeople"]].tolist() == ["s-hiv", "850"]
    ok(tmp_path, "--clear-passes")
    assert "3+" in ok(tmp_path, "--next", "text")


def test_the_same_text_takes_the_value_without_a_question(tmp_path):
    """Capitals, spaces and . , : ; only: "-" and "/" count, so "+/-" is never "+"; decided both ways: asked."""
    posneg_files(tmp_path, [("+", "1", "1", "50"), ("Tulos: neg", "0", "1", "40"), ("tulos:neg", "NA", "1", "30"),
                            ("ei neg.", "NA", "1", "20")],
                 [("+", "50"), ("Tulos: neg", "40"), ("tulos:neg", "30"), ("ei neg.", "20"), ("negat.", "10"), (" + ", "10"),
                  ("+/-", "10"), ("-+", "10"), ("Ei Neg", "10"), ("TULOS NEG", "150")])
    assert "TULOS NEG" in ok(tmp_path, "--next", "text")
    ok(tmp_path, "--write")
    got = posneg_table(tmp_path)
    assert got["negat."] == ("0", "1", "10") and got[" + "] == ("1", "1", "10") and got["Ei Neg"] == ("NA", "1", "10")
    assert got["+/-"] == got["-+"] == ("NA", "0", "10") and got["TULOS NEG"] == ("NA", "0", "150")
    notes = read_tsv(tmp_path / "table.tsv").set_index("MEASUREMENT_FREE_TEXT")["NOTES"]
    assert notes["negat."] == "same as: NEGAT"


CHANGED_TABLE = [("Tutkimuksen tulos: NEGAT Matti", "0", "1", "40"), ("Lausunto: NEGAT Turku", "0", "1", "30"),
                 ("Aivan muu teksti posit", "1", "1", "20")]  # the last: nothing like it in the tally
CHANGED_TALLY = [("Tutkimuksen tulos: NEGAT NNNNN", "41"), ("Lausunto: NEGAT NNNNN", "29"), ("Lausunto: POSIT NNNNN", "9")]


def test_changed_texts_answered_or_kept(tmp_path):
    """An answered pair drops the gone row, with any value; one not answered keeps it, NA counts, and comes up again;
    a gone text like nothing in the tally is dropped. Few rows don't matter; another pos/neg word is no pair."""
    posneg_files(tmp_path, CHANGED_TABLE, CHANGED_TALLY)
    ok(tmp_path, "--accept-tally")  # 1 of 4 decided texts gone: over the limit in a table this small
    assert "Matti" in ok(tmp_path, "--next", "changed")
    assert "GONE" in ok(tmp_path, "--card", "--propose", "0")
    ok(tmp_path, "--decide", "carry")
    assert "Turku" in ok(tmp_path, "--next", "changed")
    ok(tmp_path, "--decide", "1=pass")
    assert "nothing left" in ok(tmp_path, "--next", "changed")
    seen = ok(tmp_path, "--preview")
    assert "NOTHING LIKE IT" in seen and "Aivan muu teksti posit" in seen.split("gone texts kept")[0] and "Turku" in seen.split("gone texts kept")[1]
    ok(tmp_path, "--write")
    want = {"NEGAT": ("0", "1", "9500"), "Tutkimuksen tulos: NEGAT NNNNN": ("0", "1", "41"),
            "Lausunto: NEGAT NNNNN": ("NA", "0", "29"), "Lausunto: POSIT NNNNN": ("NA", "0", "9"),
            "Lausunto: NEGAT Turku": ("0", "1", "NA")}
    assert posneg_table(tmp_path) == want
    (tmp_path / "work" / "decisions.tsv").unlink()  # the next review, on the same data
    ok(tmp_path, "--write")
    assert posneg_table(tmp_path) == want
    assert "Turku" in ok(tmp_path, "--next", "changed")
    ok(tmp_path, "--decide", "1=NA")
    ok(tmp_path, "--write")
    got = posneg_table(tmp_path)
    assert "Lausunto: NEGAT Turku" not in got and got["Lausunto: NEGAT NNNNN"] == ("NA", "1", "29")


def test_a_changed_text_like_two_gone_ones_says_when_they_disagree(tmp_path):
    posneg_files(tmp_path, [("Lausunto: NEGAT Turku", "0", "1", "30"), ("Lausunto: NEGAT Turun", "NA", "1", "30")],
                 [("Lausunto: NEGAT NNNNN", "60")])
    ok(tmp_path, "--next", "changed")
    card = ok(tmp_path, "--card", "--propose", "0")
    assert "Lausunto: NEGAT Turun" in card.split("PROPOSED")[0]  # the closest one, by a letter
    assert "MIXED" in card and '"Lausunto: NEGAT Turku"=0' in card


def test_gone_texts_decided_both_ways_are_asked_never_lost(tmp_path):
    """Short and rare, the same text but for punctuation: no value is copied, and both rows stay until it is answered."""
    posneg_files(tmp_path, [("abc pos.", "1", "1", "20", "seen"), ("abc pos,", "NA", "1", "20")], [("abc pos", "40")])
    ok(tmp_path, "--write")
    assert posneg_table(tmp_path) == {"NEGAT": ("0", "1", "9500"), "abc pos": ("NA", "0", "40"), "abc pos.": ("1", "1", "NA"),
                                      "abc pos,": ("NA", "1", "NA")}
    ok(tmp_path, "--next", "changed")
    assert "MIXED" in ok(tmp_path, "--card", "--propose", "1")
    ok(tmp_path, "--decide", "1=1")
    ok(tmp_path, "--write")
    assert posneg_table(tmp_path) == {"NEGAT": ("0", "1", "9500"), "abc pos": ("1", "1", "40")}


def test_texts_under_the_floor_do_not_exist(tmp_path, monkeypatch):
    """Under 100 rows: not listed, asked, copied, evidence or written, decided or not; and no partial-run alarm."""
    monkeypatch.setattr(config, "POS_TEXT_MIN_RECORDS", 100)
    posneg_files(tmp_path, [("pos?", "NA", "1", "150"), ("+", "1", "1", "99"), ("Neg Turku", "0", "1", "60"), ("ks pos", "NA", "0", "20")],
                 [("pos?", "160"), ("+", "99"), (" + ", "100"), ("neg.", "99"), ("Neg NNNNN", "60")])
    assert " + " in ok(tmp_path, "--next", "text")  # nothing to copy: "+" is too rare now
    listed = ok(tmp_path, "--todo") + ok(tmp_path, "--next", "changed")
    assert "Turku" not in listed and "NNNNN" not in listed
    assert "dropped: 3" in ok(tmp_path, "--preview")
    ok(tmp_path, "--write")
    assert posneg_table(tmp_path) == {"NEGAT": ("0", "1", "9500"), "pos?": ("NA", "1", "160"), " + ": ("NA", "0", "100")}
    ok(tmp_path, "--report")


def test_clear_texts_are_one_screen_with_their_values(tmp_path):
    """Similar decided texts that agree: proposed together; disagreeing, several results or nothing similar: alone."""
    posneg_files(tmp_path, [("Tulos: 1+", "1", "1", "90"), ("Lausunto neg Oulu", "0", "1", "80"), ("Koe neg x", "0", "1", "70"), ("KOE NEG, X", "NA", "1", "60")],
                 [("Tulos: 1+", "90"), ("Lausunto neg Oulu", "80"), ("Koe neg x", "70"), ("KOE NEG, X", "60"), ("Tulos: ++", "50"), ("Tulos: +-", "40"),
                  ("Lausunto pos Oulu", "30"), ("+02:00", "25"), ("koe neg.x", "20"), ("aivan uusi pos", "10")])
    card = ok(tmp_path, "--next", "clear", "--card")
    batch = read_tsv(tmp_path / "work" / "batch.tsv")
    assert dict(zip(batch["TEXT"], batch["carry"])) == {"Tulos: ++": "1", "Tulos: +-": "NA", "Lausunto pos Oulu": "1", "+02:00": "NA"}
    assert '"Tulos: 1+" = 1 (90 rows)' in card and "4, similar" in card
    nxt = ok(tmp_path, "--decide", "carry", "--next", "text", "--card")  # answer and the next card in one call
    assert "TEXT   koe neg.x" in nxt and "PROPOSED   ?" in nxt and "MIXED  1:0 0:1 NA:1" in nxt
    assert "PROPOSED   ?   no similar" in ok(tmp_path, "--decide", "1=0", "--next", "text", "--card")
    assert "PROPOSED   1   my reason" in ok(tmp_path, "--card", "--propose", "1", "--why", "my reason")
    ok(tmp_path, "--decide", "1=pass")
    ok(tmp_path, "--write")
    got = posneg_table(tmp_path)
    assert got["Tulos: ++"][0] == got["Lausunto pos Oulu"][0] == "1" and got["+02:00"] == ("NA", "1", "25")
    assert got["koe neg.x"] == ("0", "1", "20") and got["aivan uusi pos"] == ("NA", "0", "10")


def test_a_screen_fits_in_a_question(tmp_path):
    texts = [(f"Tulos {'x' * i} kommentti {'pitkä ' * 30}: 2+", str(100 + i)) for i in range(20)]
    base = [(t.replace("2+", "3+"), "1", "1", n) for t, n in texts]
    posneg_files(tmp_path, base, [(t, n) for t, _, _, n in base] + texts)
    seen, more = [], ok(tmp_path, "--next", "clear", "--card")
    while "nothing left" not in more:
        assert len(more) < review.QUESTION - 50 and "NOTE" not in more
        seen += read_tsv(tmp_path / "work" / "batch.tsv")["TEXT"].tolist()
        more = ok(tmp_path, "--decide", "carry", "--next", "clear", "--card").split("decisions.tsv", 1)[1]
    assert sorted(seen) == sorted(t for t, _ in texts)


def test_a_short_changed_text_names_the_gone_one(tmp_path):
    """Too short to be paired as a changed text: still asked alone, with the gone text's value in the reason."""
    posneg_files(tmp_path, [("negat Lomake", "0", "1", "117")], [("negat Blankett", "117")])
    ok(tmp_path, "--accept-tally")
    assert 'gone from the data: "negat Lomake" = 0 (117 rows)' in ok(tmp_path, "--next", "text", "--card")


def test_a_decision_against_its_similar_texts_comes_up_until_kept(tmp_path):
    texts = [("Tulos: neg", "0", "1", "90"), ("tulos neg", "0", "1", "80"), ("TULOS: NEG", "NA", "1", "70")]
    posneg_files(tmp_path, texts, [(t, n) for t, _, _, n in texts])
    assert "NA -> 0" in ok(tmp_path, "--next", "odd", "--card")
    assert read_tsv(tmp_path / "work" / "batch.tsv")["TEXT"].tolist() == ["TULOS: NEG"]
    ok(tmp_path, "--decide", "1=NA", "--note", "1", "kept: another form")
    ok(tmp_path, "--write")
    (tmp_path / "work" / "decisions.tsv").unlink()  # the next review
    assert "nothing left" in ok(tmp_path, "--next", "odd")


def test_a_text_that_became_rare_is_not_gone(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "POS_TEXT_MIN_RECORDS", 100)
    posneg_files(tmp_path, [("Vastaus: neg Lomake", "0", "1", "242")], [("Vastaus: neg Lomake", "95"), ("Vastaus: neg Lomakf", "150")])
    assert "gone from the data\n(no rows)" in ok(tmp_path, "--todo")
    assert "nothing left" in ok(tmp_path, "--next", "changed")  # it is still there: the other is no change of it
    seen = ok(tmp_path, "--preview")
    assert "their rows are dropped: 0" in seen and "now or before: dropped: 1" in seen and "95" in seen
    ok(tmp_path, "--write")
    assert "Vastaus: neg Lomake" not in posneg_table(tmp_path)


@pytest.mark.parametrize("gone, now", [("Resultat virtsa: +", "Resultat virtsa: +-"), ("Resultat virtsa: +", "Resultat virtsa: +/-"),
                                       ("Resultat virtsa: 1+", "Resultat virtsa: 2+"),
                                       ("KOE_TULOS_NEG_ABCDEF", "KOE_TULOS_POS_ABCDEF"),
                                       ("HPV16 neg HPV18 pos", "HPV16 pos HPV18 neg")])
def test_another_result_is_no_changed_spelling(tmp_path, gone, now):
    posneg_files(tmp_path, [(gone, "1", "1", "20")], [(now, "20")])
    ok(tmp_path, "--accept-tally")
    assert "nothing left" in ok(tmp_path, "--next", "changed")
    assert "NOTHING LIKE IT" in ok(tmp_path, "--preview")


def test_a_text_that_was_rare_can_replace_a_gone_one(tmp_path):
    """It has no row in the table, whether or not it was in the last run; one with a row was there next to the gone one."""
    posneg_files(tmp_path, [("Lausunto ABC neg", "0", "1", "500", "a note"), ("Lausunto ABD neg", "NA", "0", "180")],
                 [("Lausunto ABE neg", "90"), ("Lausunto ABD neg", "180")])
    ok(tmp_path, "--accept-tally")
    ok(tmp_path, "--next", "changed")
    batch = read_tsv(tmp_path / "work" / "batch.tsv")
    assert batch["TEXT"].tolist() == ["Lausunto ABE neg"]
    ok(tmp_path, "--decide", "carry")
    ok(tmp_path, "--write")
    got = read_tsv(tmp_path / "table.tsv").set_index("MEASUREMENT_FREE_TEXT")
    assert got.loc["Lausunto ABE neg", ["extracted::IS_POS", "NOTES"]].tolist() == ["0", "a note"]


def test_texts_changed_the_same_way_are_one_question(tmp_path):
    old = [(f"näyte {i} otettu, tulos {w}", v, "1", "20") for i, w, v in (("yksi", "neg", "0"), ("kaksi", "posit", "1"))]
    posneg_files(tmp_path, old, [(t.replace("ä", "?"), n) for t, _, _, n in old])
    ok(tmp_path, "--next", "changed")
    card = ok(tmp_path, "--card", "--propose", "carry both over")
    assert "2, changed the same way" in card and "'ä' -> '?'" in card
    grp = read_tsv(tmp_path / "work" / "batch.tsv")["grp"][0]
    ok(tmp_path, "--next", f"one:{grp}")  # opened one by one, then the rest as a group again
    assert "GONE" in ok(tmp_path, "--card", "--propose", "0")
    ok(tmp_path, "--next", "changed")
    ok(tmp_path, "--decide", "carry")
    ok(tmp_path, "--write")
    assert posneg_table(tmp_path) == {"NEGAT": ("0", "1", "9500"), "n?yte yksi otettu, tulos neg": ("0", "1", "20"),
                                      "n?yte kaksi otettu, tulos posit": ("1", "1", "20")}


def test_a_rare_text_next_to_a_changed_one_is_no_question(tmp_path):
    """Lomake became Blankett; "NEGAT tuloste" was there all along, too rare for a row in the table."""
    posneg_files(tmp_path, [("Resultat: NEGAT Lomake", "0", "1", "90")],
                 [("Resultat: NEGAT Blomkett", "90"), ("Resultat: NEGAT L-kaavake", "9")])
    ok(tmp_path, "--next", "changed")
    assert read_tsv(tmp_path / "work" / "batch.tsv")["TEXT"].tolist() == ["Resultat: NEGAT Blomkett"]


def test_a_tally_with_a_personal_text_is_refused(tmp_path):
    posneg_files(tmp_path, [], [("Tulos 13.08.26 16:55: negat", "150")])
    for args in (["--todo"], ["--write"]):
        done = run("posneg", tmp_path, *args)
        assert done.returncode != 0 and "1 text(s) with a date" in done.stderr and "13.08" not in done.stderr


def test_leftovers_are_dropped_only_when_told(tmp_path):
    posneg_files(tmp_path, [("Lausunto: NEGAT Turku", "0", "1", "NA")], [])
    before = (tmp_path / "table.tsv").read_bytes()
    assert "Turku" in ok(tmp_path, "--drop-gone")
    assert (tmp_path / "table.tsv").read_bytes() == before
    ok(tmp_path, "--drop-gone", "now")
    assert list(posneg_table(tmp_path)) == ["NEGAT"]


def test_a_partial_tally_stops_until_accepted(tmp_path):
    """Fewer rows, or as many but with decided texts missing; the word given holds for that file only."""
    rare = [(f"{w} pos", "1", "1", "10") for w in ("a", "b", "c")]
    posneg_files(tmp_path, rare, [(t, n) for t, _, _, n in rare])
    ok(tmp_path, "--todo")
    small = read_tsv(tmp_path / "tally.tsv")
    before = (tmp_path / "table.tsv").read_bytes()
    for tally, why in ((small.replace("9500", "8000"), "-11.1%"), (small.iloc[:3], "1 of 4 gone")):
        write_tsv(tally, tmp_path / "tally.tsv")
        for args in (["--todo"], ["--next", "text"], ["--write"]):
            done = run("posneg", tmp_path, *args)
            assert done.returncode != 0 and why in done.stderr, done.stderr
    assert (tmp_path / "table.tsv").read_bytes() == before
    ok(tmp_path, "--accept-tally")
    ok(tmp_path, "--write")
    write_tsv(small.iloc[:2], tmp_path / "tally.tsv")
    assert "partial run" in run("posneg", tmp_path, "--write").stderr


def test_the_tally_of_a_test_run_is_refused(tmp_path):
    posneg_files(tmp_path, [], [])
    (tmp_path / "run.log").write_text("2026-12-23 10:00:00 - INFO     - META args chunk_size=1 test=True\n")
    for args in (["--todo"], ["--accept-tally"], ["--write"]):
        done = run("posneg", tmp_path, *args)
        assert done.returncode != 0 and "--test run" in done.stderr
    (tmp_path / "run.log").write_text("2026-12-23 10:00:00 - INFO     - META args chunk_size=1 test=False\n")
    ok(tmp_path, "--todo")


def test_write_refuses_to_lose_a_row(tmp_path):
    posneg_files(tmp_path, [("pos?", "NA", "1", "50")], [("pos?", "60")])
    before = (tmp_path / "table.tsv").read_bytes()
    S = review.load_spec(str(SPECS["posneg"]))
    S.WRITE = "SELECT * FROM m WHERE TEXT<>'pos?'"
    args = argparse.Namespace(table=str(tmp_path / "table.tsv"), tally=str(tmp_path / "tally.tsv"),
                              work=str(tmp_path / "work"))
    (tmp_path / "work").mkdir()
    with pytest.raises(SystemExit, match="1 row.s. of the table would be lost"):
        review.write_table(S, args, review.connect(S, args))
    assert (tmp_path / "table.tsv").read_bytes() == before


# --- ref ---------------------------------------------------------------------------------------------------------------

def test_ref_override_answer_takes_the_tally_parse(tmp_path):
    cols = ["test_name", "ref_text", "use", "lower", "upper", "lower_override", "upper_override", "status", "rest",
            "sex_text", "age_lo", "age_hi", "flags", "n", "people", "NOTES"]
    table = pd.DataFrame([["b-hb", "117-155", "yes", "117", "155", "", "", "range", "", "", "", "", "", "500", "400", ""],
                          ["p-crp", "<10 mg/l", "", "", "", "", "", "unparsed", "", "", "", "", "", "90", "80", ""]],
                         columns=cols)
    tally = table.reindex(columns=ref_text_limits.TALLY_COLS, fill_value="")
    tally.loc[1, ["status", "upper", "n"]] = ["upper", "10", "95"]
    write_tsv(table, tmp_path / "table.tsv", "\\")
    write_tsv(tally, tmp_path / "tally.tsv", "\\")
    assert run("ref", tmp_path, "--next").returncode == 0  # the most rows: b-hb isn't to review, p-crp is
    done = run("ref", tmp_path, "--decide", "1=override:..8")
    assert done.returncode == 0, done.stderr
    assert run("ref", tmp_path, "--write").returncode == 0
    got = read_tsv(tmp_path / "table.tsv", "\\").set_index(["test_name", "ref_text"])
    assert got.loc[("p-crp", "<10 mg/l"), ["use", "upper", "upper_override", "status", "n"]].tolist() == \
        ["yes", "10", "8", "upper", "95"]
    assert got.loc[("b-hb", "117-155"), ["use", "lower", "upper"]].tolist() == ["yes", "117", "155"]


# --- status and commit, on a throwaway repository ----------------------------------------------------------------------

@pytest.fixture
def repo(tmp_path, monkeypatch):
    """A git repository with one table, on branch dev; the spec pointed at it."""
    root = tmp_path / "repo"
    (root / "data").mkdir(parents=True)
    table = root / "data" / "pos_text_mapping.tsv"
    write_tsv(pd.DataFrame([["NEG", "0", "1", "u-prot", "9", "8", "NA"]], columns=POS_COLS), table)
    (root / "other.txt").write_text("x\n")
    git = lambda *a: subprocess.run(["git", "-C", str(root), *a], check=True, capture_output=True)
    git("init", "-q", "-b", "master")
    git("config", "user.email", "test@example.invalid")
    git("config", "user.name", "test")
    git("config", "core.hooksPath", "/dev/null")
    git("add", ".")
    git("commit", "-q", "-m", "init")
    monkeypatch.setattr(config, "REPO_DIR", root)
    S = review.load_spec(str(SPECS["posneg"]))
    S.TABLE_FILE = table
    work = tmp_path / "work"
    work.mkdir()
    return S, root, table, work, git


def test_status_says_where_the_last_review_stands(repo, capsys):
    S, root, table, work, git = repo
    args = argparse.Namespace(work=str(work))
    review.show_status(S, args)
    assert "clean: start the review" in capsys.readouterr().out
    (work / "decisions.tsv").write_text("TEXT\tIS_POS\tNOTES\nNEG\t0\t\n")
    review.show_status(S, args)
    assert "stopped before writing" in capsys.readouterr().out
    table.write_text(table.read_text().replace("\t9\t8\t", "\t10\t8\t"))
    review.show_status(S, args)
    assert "written but not committed" in capsys.readouterr().out


def test_quiet_status_speaks_only_when_a_review_is_open(repo, capsys):
    S, root, table, work, git = repo
    args = argparse.Namespace(work=str(work), quiet=True)
    review.show_status(S, args)
    assert capsys.readouterr().out == ""
    (work / "decisions.tsv").write_text("TEXT\tIS_POS\tNOTES\nNEG\tpass\t\n")
    review.show_status(S, args)
    assert "0 answered, 1 passed" in capsys.readouterr().out


def test_status_without_git_says_it_cant_compare(tmp_path, monkeypatch, capsys):
    """A copy with no .git (e.g. synced to the data environment): no review open reads as clean, not as changed."""
    root = tmp_path / "copy"
    root.mkdir()
    monkeypatch.setattr(config, "REPO_DIR", root)
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))  # no repository above tmp_path either
    S = review.load_spec(str(SPECS["posneg"]))
    S.TABLE_FILE = root / "pos_text_mapping.tsv"
    S.TABLE_FILE.write_text("x\n")
    work = tmp_path / "work"
    work.mkdir()
    assert review.table_changed(S) is None
    review.show_status(S, argparse.Namespace(work=str(work), quiet=True))
    assert capsys.readouterr().out == ""
    review.show_status(S, argparse.Namespace(work=str(work), quiet=False))
    assert "git can't tell here" in capsys.readouterr().out


def test_commit_takes_the_table_alone_and_never_on_master(repo, monkeypatch, capsys):
    S, root, table, work, git = repo
    args = argparse.Namespace(work=str(work), commit="kanta_test_2026_12_22")
    table.write_text(table.read_text().replace("\t9\t8\t", "\t10\t8\t"))
    (root / "other.txt").write_text("staged too\n")
    git("add", "other.txt")
    (work / "decisions.tsv").write_text("TEXT\tIS_POS\tNOTES\n")
    monkeypatch.setattr("sys.stdin", io.StringIO("the report"))
    with pytest.raises(SystemExit, match="on master"):
        review.commit(S, args)
    git("checkout", "-q", "-b", "dev")
    review.commit(S, args)
    log = subprocess.run(["git", "-C", str(root), "show", "--stat", "--format=%B", "HEAD"], capture_output=True,
                         text=True).stdout
    assert log.startswith("data: pos_text_mapping from kanta_test_2026_12_22\n\nthe report")
    assert "pos_text_mapping.tsv" in log and "other.txt" not in log
    assert not (work / "decisions.tsv").exists() and list(work.glob("decisions_*.tsv"))
    git("checkout", "-q", "--detach")
    with pytest.raises(SystemExit, match="detached HEAD"):
        review.commit(S, args)


def test_a_tally_with_a_small_count_is_refused(tmp_path):
    """The tally's counts go into a committed table: a key under the people threshold stops every command that reads
    it, so the gate holds even if the skill's scan step is skipped."""
    posneg_files(tmp_path, [], [])
    tally = read_tsv(tmp_path / "tally.tsv")
    tally.loc[len(tally)] = ["NEGAT ks. lausunto", "u-prot", "40", "3"]
    write_tsv(tally, tmp_path / "tally.tsv")
    before = (tmp_path / "table.tsv").read_bytes()
    for args in (["--next", "text"], ["--write"], ["--todo"]):
        done = run("posneg", tmp_path, *args)
        assert done.returncode != 0 and "under the people threshold" in done.stderr, args
    assert (tmp_path / "table.tsv").read_bytes() == before


def test_a_tally_with_a_doubled_key_is_refused_before_the_review(tmp_path):
    posneg_files(tmp_path, [], [])
    tally = read_tsv(tmp_path / "tally.tsv")
    tally.loc[len(tally)] = ["NEGAT", "u-prot", "12", "9"]
    write_tsv(tally, tmp_path / "tally.tsv")
    done = run("posneg", tmp_path, "--next", "text")
    assert done.returncode != 0 and "share a key" in done.stderr

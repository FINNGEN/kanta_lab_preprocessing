""".claude/skills/_shared/review.py, the runner of the review skills (/update-posneg, /update-ref), on copies of the
tables and made-up tallies in tmp_path: the write step rebuilds each committed table byte for byte, applies answers,
refuses to lose rows; passes; status and commit on a throwaway git repository."""
import argparse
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


def run(spec, tmp_path, *args, stdin=""):
    """The runner on tmp copies: --table tmp_path/table.tsv, --tally tmp_path/tally.tsv, --work tmp_path/work."""
    cmd = [sys.executable, str(RUNNER), "--spec", str(SPECS[spec]), "--table", str(tmp_path / "table.tsv"),
           "--tally", str(tmp_path / "tally.tsv"), "--work", str(tmp_path / "work"), *args]
    done = subprocess.run(cmd, input=stdin, capture_output=True, text=True,
                          env={"PYTHONDONTWRITEBYTECODE": "1", "PATH": "/usr/bin:/bin"})
    return done


def read_tsv(path, escapechar=None):
    return pd.read_csv(path, sep="\t", dtype=str, keep_default_na=False, quoting=csv.QUOTE_NONE, escapechar=escapechar)


def write_tsv(df, path, escapechar=None):
    df.to_csv(path, sep="\t", index=False, quoting=csv.QUOTE_NONE, escapechar=escapechar, lineterminator="\n")


def own_tally(spec, tmp_path):
    """The committed table copied to table.tsv, and a tally made of its own counts (and parse) as tally.tsv."""
    if spec == "posneg":
        table = read_tsv(config.POS_TEXT_MAP_FILE)
        tally = table[["harmonization_omop::OMOP_ID", "MEASUREMENT_FREE_TEXT", "DESC", "COUNT", "Npeople"]]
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
    done = run(spec, tmp_path, "--write")
    assert done.returncode == 0, done.stderr
    assert (tmp_path / "table.tsv").read_bytes() == src.read_bytes()
    assert not list(tmp_path.glob(".*.writing"))


# --- posneg on a made-up table ----------------------------------------------------------------------------------------

POS_COLS = ["harmonization_omop::OMOP_ID", "MEASUREMENT_FREE_TEXT", "extracted::IS_POS", "DECIDED", "DESC", "COUNT",
            "Npeople", "NOTES"]


def posneg_case(tmp_path):
    table = pd.DataFrame([["*", "NEG", "0", "1", "*", "900", "800", "NA"],
                          ["*", "pos?", "NA", "0", "*", "50", "40", "NA"],
                          ["111", "++", "NA", "0", "Strip", "30", "20", "NA"]], columns=POS_COLS)
    tally = pd.DataFrame([["*", "NEG", "*", "950", "850"],       # counts refreshed
                          ["*", "pos?", "*", "60", "45"],
                          ["111", "++", "Strip", "35", "25"],
                          ["222", "NEG", "Other", "70", "60"],    # new test key of a decided '*' text: copied, no question
                          ["*", "POSITIIVINEN", "*", "80", "70"],  # new '*' key
                          ["333", "3+", "Genotype", "8", "6"]],   # new test key, left unanswered: stays out
                         columns=POS_COLS[:2] + ["DESC", "COUNT", "Npeople"])
    write_tsv(table, tmp_path / "table.tsv")
    write_tsv(tally, tmp_path / "tally.tsv")


def test_posneg_answers_are_written_with_the_copies_and_refreshed_counts(tmp_path):
    posneg_case(tmp_path)
    sql = "SELECT * FROM cand WHERE TEXT IN ('POSITIIVINEN', 'pos?', '++') ORDER BY TEXT"  # ++, POSITIIVINEN, pos?
    assert run("posneg", tmp_path, "--save", "batch", stdin=sql).returncode == 0
    done = run("posneg", tmp_path, "--decide", "1=1 2=1 3=NA", "--note", "3", "a question")
    assert done.returncode == 0, done.stderr
    done = run("posneg", tmp_path, "--write")
    assert done.returncode == 0, done.stderr
    got = read_tsv(tmp_path / "table.tsv").set_index(["harmonization_omop::OMOP_ID", "MEASUREMENT_FREE_TEXT"])
    assert got.loc[("111", "++"), ["extracted::IS_POS", "DECIDED"]].tolist() == ["1", "1"]
    assert got.loc[("*", "POSITIIVINEN"), ["extracted::IS_POS", "DECIDED", "COUNT"]].tolist() == ["1", "1", "80"]
    assert got.loc[("*", "pos?"), ["extracted::IS_POS", "DECIDED", "NOTES"]].tolist() == ["NA", "1", "a question"]
    assert got.loc[("222", "NEG"), ["extracted::IS_POS", "DECIDED"]].tolist() == ["0", "1"]  # the '*' value
    assert got.loc[("*", "NEG"), ["COUNT", "Npeople"]].tolist() == ["950", "850"]
    assert ("333", "3+") not in got.index
    assert list(got["COUNT"].astype(int)) == sorted(got["COUNT"].astype(int), reverse=True)


def test_a_pass_skips_an_entry_until_the_passes_are_cleared(tmp_path):
    posneg_case(tmp_path)
    first = run("posneg", tmp_path, "--next", "test").stdout
    assert "++" in first
    assert run("posneg", tmp_path, "--decide", "1=pass").returncode == 0
    assert "3+" in run("posneg", tmp_path, "--next", "test").stdout  # the next one
    assert run("posneg", tmp_path, "--clear-passes").returncode == 0
    assert "++" in run("posneg", tmp_path, "--next", "test").stdout
    run("posneg", tmp_path, "--decide", "1=pass")
    run("posneg", tmp_path, "--write")  # a pass is no answer: nothing written for it
    got = read_tsv(tmp_path / "table.tsv")
    assert got.loc[got["MEASUREMENT_FREE_TEXT"] == "++", "DECIDED"].tolist() == ["0"]


def test_write_refuses_to_lose_a_row(tmp_path):
    posneg_case(tmp_path)
    before = (tmp_path / "table.tsv").read_bytes()
    S = review.load_spec(str(SPECS["posneg"]))
    S.WRITE = "SELECT * FROM m WHERE TEXT<>'pos?'"
    args = argparse.Namespace(table=str(tmp_path / "table.tsv"), tally=str(tmp_path / "tally.tsv"),
                              work=str(tmp_path / "work"))
    (tmp_path / "work").mkdir()
    with pytest.raises(SystemExit, match="1 row.s. of the table would be lost"):
        review.write_table(S, args, review.connect(S, args))
    assert (tmp_path / "table.tsv").read_bytes() == before


def test_a_moved_concept_is_carried_over_as_one_group(repo, capsys):
    """Concept 111's texts turn up under 222 with about the same rows: one group, each text with its old value, also
    after an answer inside it. 333 shares the texts but not the rows, 444 only two texts: no groups."""
    S, root, table, work, git = repo
    old = [["111", "+", "1", "1", "Protein by strip", "900"], ["111", "++", "1", "1", "Protein by strip", "300"],
           ["111", "+/-", "NA", "1", "Protein by strip", "50"], ["*", "NEG", "0", "1", "*", "9"]]
    write_tsv(pd.DataFrame([[*r, "8", "NA"] for r in old], columns=POS_COLS), table)
    git("commit", "-qam", "table")
    new = [["222", "+", "920"], ["222", "++", "310"], ["222", "+/-", "55"], ["222", "3+", "20"],
           ["333", "+", "30"], ["333", "++", "20"], ["333", "+/-", "10"], ["444", "+", "900"], ["444", "++", "300"]]
    tally = table.parent / "tally.tsv"
    write_tsv(pd.DataFrame([[o, x, "Protein", n, "8"] for o, x, n in new],
                           columns=POS_COLS[:2] + ["DESC", "COUNT", "Npeople"]), tally)
    args = argparse.Namespace(table=str(table), tally=str(tally), work=str(work), next="move", note=None,
                              propose="carry", why=None)
    con = review.connect(S, args)
    assert con.sql("SELECT OMOP, old_omop FROM moves").fetchall() == [("222", "111")]
    review.next_entry(S, args, con)
    batch = read_tsv(work / "batch.tsv")
    assert dict(zip(batch["TEXT"], batch["carry"])) == {"+": "1", "++": "1", "+/-": "NA"}
    text = "\n".join(S.card(batch.iloc[0].to_dict(), con, args, review.box, review.lines))
    assert "previous decisions probably still hold" in text and "1 more on this concept" in text

    args.next = "one:222"  # opened one by one: the first text gets another value, the rest stays a group
    review.next_entry(S, args, con)
    args.decide = "1=NA"
    review.decide(S, args)
    args.next = "move"
    review.next_entry(S, args, review.connect(S, args))
    args.decide = "carry"
    review.decide(S, args)
    capsys.readouterr()
    con = review.connect(S, args)
    review.next_entry(S, args, con)
    assert "nothing left in the move pass" in capsys.readouterr().out
    review.write_table(S, args, con)
    got = read_tsv(table)
    got = got[got["harmonization_omop::OMOP_ID"] == "222"]
    assert dict(zip(got["MEASUREMENT_FREE_TEXT"], got["extracted::IS_POS"])) == {"+": "NA", "++": "1", "+/-": "NA"}
    title, sql = next(q for q in S.REPORT if "carried over" in q[0])
    assert review.connect(S, args).sql(sql).fetchall() == [("111", "222", 2, 1)]


def test_prune_lists_then_drops_only_what_is_safe(repo, tmp_path, monkeypatch, capsys):
    """Concept 999 is gone from the harmonisation table (soft); 222's 4+ is only missing from the tally (hard)."""
    _, root, table, work, git = repo
    harmonisation = tmp_path / "harmonisationTable.tsv"
    harmonisation.write_text("concept_id\tconcept_name\n222\tProtein\n")
    monkeypatch.setattr(config, "HARMONISATION_TABLE_FILE", harmonisation)
    S = review.load_spec(str(SPECS["posneg"]))
    S.TABLE_FILE = table
    rows = [["*", "NEG", "0", "1", "*"], ["222", "+", "1", "1", "Protein"], ["222", "4+", "1", "1", "Protein"],
            ["999", "+", "1", "1", "Old"], ["999", "++", "NA", "0", "Old"], ["999", "+++", "1", "1", "Old"]]
    write_tsv(pd.DataFrame([[*r, "9", "8", "NA"] for r in rows], columns=POS_COLS), table)
    before = table.read_bytes()
    tally = tmp_path / "tally" / "tally.tsv"
    tally.parent.mkdir()
    write_tsv(pd.DataFrame([["*", "NEG", "*", "9", "8"], ["222", "+", "Protein", "9", "8"]],
                           columns=POS_COLS[:2] + ["DESC", "COUNT", "Npeople"]), tally)
    log = tally.parent / "run.log"

    def write_log(test, sha):
        meta = [f"META args {'chunk_size=1 test=' + test}", f"META table engine/data/harmonisationTable.tsv sha256 {sha}"]
        log.write_text("".join(f"2026-12-23 10:00:00 - INFO     - {x}\n" for x in meta))

    def prune(kind, drop=None):
        args = argparse.Namespace(table=str(table), tally=str(tally), work=str(work), prune=kind, drop=drop)
        review.prune(S, args, review.connect(S, args))
        return capsys.readouterr().out

    sha = review.refs_lock.sha256(harmonisation)
    write_log("True", "other")
    (work / "decisions.tsv").write_text("OMOP\tTEXT\tIS_POS\tNOTES\n*\tNEG\tpass\t\n")
    out = prune("soft")  # listing always works, and says what blocks the drop
    assert "soft prune: 3 of 6 rows: 1 undecided, 1 decided and also on a row that stays, 1 decided only here" in out
    for reason in ("answers or passes", "differs from HEAD", "full one", "another harmonisation table"):
        assert reason in out
    with pytest.raises(SystemExit, match="not dropped"):
        prune("soft", [])
    assert table.read_bytes() == before

    git("commit", "-qam", "table")
    (work / "decisions.tsv").unlink()
    write_log("False", sha)
    with pytest.raises(SystemExit, match="not the number of a row decided only here"):
        prune("soft", ["2"])
    assert table.read_bytes() == before
    assert "dropped 2, 4 rows left" in prune("soft", [])
    left = read_tsv(table)[POS_COLS[:2]].values.tolist()
    assert left == [["*", "NEG"], ["222", "+"], ["222", "4+"], ["999", "+++"]]  # 999's +++: decided nowhere else

    git("commit", "-qam", "soft prune")
    assert "hard prune: 2 of 4 rows" in prune("hard")
    assert "dropped 1, 3 rows left" in prune("hard", ["1"])


def test_prune_waits_for_the_moved_concepts(repo, tmp_path, monkeypatch, capsys):
    _, root, table, work, git = repo
    harmonisation = tmp_path / "harmonisationTable.tsv"
    harmonisation.write_text("concept_id\n222\n")
    monkeypatch.setattr(config, "HARMONISATION_TABLE_FILE", harmonisation)
    S = review.load_spec(str(SPECS["posneg"]))
    S.TABLE_FILE = table
    write_tsv(pd.DataFrame([["111", x, "1", "1", "Old", "90", "8", "NA"] for x in ("+", "++", "+++")],
                           columns=POS_COLS), table)
    git("commit", "-qam", "table")
    tally = tmp_path / "tally.tsv"
    write_tsv(pd.DataFrame([["222", x, "New", "90", "8"] for x in ("+", "++", "+++")],
                           columns=POS_COLS[:2] + ["DESC", "COUNT", "Npeople"]), tally)
    args = argparse.Namespace(table=str(table), tally=str(tally), work=str(work), prune="soft", drop=[])
    with pytest.raises(SystemExit, match="1 moved concept"):
        review.prune(S, args, review.connect(S, args))
    assert len(read_tsv(table)) == 3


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
    write_tsv(pd.DataFrame([["*", "NEG", "0", "1", "*", "9", "8", "NA"]], columns=POS_COLS), table)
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
    (work / "decisions.tsv").write_text("OMOP\tTEXT\tIS_POS\tNOTES\n*\tNEG\t0\t\n")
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
    (work / "decisions.tsv").write_text("OMOP\tTEXT\tIS_POS\tNOTES\n*\tNEG\tpass\t\n")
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
    (work / "decisions.tsv").write_text("OMOP\tTEXT\tIS_POS\tNOTES\n")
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
    posneg_case(tmp_path)
    tally = read_tsv(tmp_path / "tally.tsv")
    tally.loc[len(tally)] = ["*", "NEGAT ks. lausunto", "*", "40", "3"]
    write_tsv(tally, tmp_path / "tally.tsv")
    before = (tmp_path / "table.tsv").read_bytes()
    for args in (["--next", "any"], ["--write"], ["--todo"]):
        done = run("posneg", tmp_path, *args)
        assert done.returncode != 0 and "under the people threshold" in done.stderr, args
    assert (tmp_path / "table.tsv").read_bytes() == before


def test_a_tally_with_a_doubled_key_is_refused_before_the_review(tmp_path):
    posneg_case(tmp_path)
    tally = read_tsv(tmp_path / "tally.tsv")
    tally.loc[len(tally)] = ["111", "++", "Strip", "12", "9"]
    write_tsv(tally, tmp_path / "tally.tsv")
    done = run("posneg", tmp_path, "--next", "test")
    assert done.returncode != 0 and "share a key" in done.stderr

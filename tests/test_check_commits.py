"""scripts/dev/check_commits.py on a throwaway repository: golden files and data tables change in commits of their own."""
import os
import shutil
import subprocess
import sys

from kanta import config

SCRIPT = config.REPO_DIR / "scripts" / "dev" / "check_commits.py"
ENV = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.org", "GIT_COMMITTER_NAME": "t",
       "GIT_COMMITTER_EMAIL": "t@example.org"}


def git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True, env=ENV).stdout


def commit(repo, message, files=(), delete=(), move=()):
    for path, text in dict(files).items():
        f = repo / path
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(text)
        git(repo, "add", path)
    for path in delete:
        git(repo, "rm", "-q", path)
    for old, new in move:
        (repo / new).parent.mkdir(parents=True, exist_ok=True)
        git(repo, "mv", old, new)
    git(repo, "commit", "-q", "-m", message)


def check(repo, base):
    r = subprocess.run([sys.executable, str(SCRIPT), base, "HEAD", "--repo", str(repo)], capture_output=True, text=True)
    return r.returncode, r.stdout


def test_commit_rules(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    golden = "tests/test_a/output_GOLDEN.json"
    table = "src/kanta/engine/data/table.tsv"
    commit(repo, "start", {"src/kanta/engine/x.py": "1", golden: "[1]", table: "a\n1\n", "src/kanta/refs/refs.lock.tsv": "l1"})
    base = git(repo, "rev-parse", "HEAD").strip()
    commit(repo, "old mixed commit, before the script", {"src/kanta/engine/x.py": "2", golden: "[2]"})
    assert check(repo, base)[0] == 0  # the script isn't committed yet: nothing checked

    script_copy = repo / "scripts" / "dev" / "check_commits.py"
    script_copy.parent.mkdir(parents=True)
    shutil.copy(SCRIPT, script_copy)
    commit(repo, "add the check", {"scripts/dev/check_commits.py": script_copy.read_text()})
    commit(repo, "engine change", {"src/kanta/engine/x.py": "3"})
    commit(repo, "goldens: after the engine change", {golden: "[3]"})
    commit(repo, "data: table and lock", {table: "a\n2\n", "src/kanta/refs/refs.lock.tsv": "l2"})
    commit(repo, "new table with its reader", {"src/kanta/engine/data/new.tsv": "b\n", "src/kanta/engine/y.py": "1"})
    commit(repo, "move unchanged table with code", {"src/kanta/engine/z.py": "1"},
           move=[("src/kanta/engine/data/new.tsv", "src/kanta/refs/data/new.tsv")])
    commit(repo, "code that ships a data reader script", {"src/kanta/qc_portal/data/fetch.py": "1", "src/kanta/engine/x.py": "4"})
    code, out = check(repo, base)
    assert code == 0, out
    assert "7 commit(s) checked" in out  # from "add the check" on; the old mixed commit is not checked

    commit(repo, "engine change that also rewrites a golden", {"src/kanta/engine/x.py": "5", golden: "[5]"})
    commit(repo, "engine change that also rewrites a table", {"src/kanta/engine/x.py": "6", table: "a\n3\n"})
    commit(repo, "summaries with code", {"published/summaries/s.tsv": "n\n9\n"})  # added: fine
    commit(repo, "summaries refresh with code", {"published/summaries/s.tsv": "n\n10\n", "README.md": "x"})
    code, out = check(repo, base)
    assert code == 1
    assert "3 break the rule" in out
    assert "modifies goldens (tests/test_a/output_GOLDEN.json) together with 1 other file(s) (src/kanta/engine/x.py)" in out
    assert "modifies data (src/kanta/engine/data/table.tsv)" in out
    assert "modifies data (published/summaries/s.tsv)" in out


def test_staged(tmp_path):
    """--staged (the pre-commit hook): the staged files as the next commit, same rule."""
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    table = "src/kanta/engine/data/table.tsv"
    commit(repo, "start", {"src/kanta/engine/x.py": "1", table: "a\n1\n"})

    def staged(files):
        for path, text in files.items():
            (repo / path).parent.mkdir(parents=True, exist_ok=True)
            (repo / path).write_text(text)
            git(repo, "add", path)
        r = subprocess.run([sys.executable, str(SCRIPT), "--staged", "--repo", str(repo)], capture_output=True, text=True)
        git(repo, "reset", "-q", "--hard")
        git(repo, "clean", "-qfd")
        return r.returncode, r.stdout

    code, out = staged({table: "a\n2\n", "src/kanta/engine/x.py": "2"})
    assert code == 1
    assert "modifies data (src/kanta/engine/data/table.tsv) together with 1 other file(s)" in out
    assert staged({table: "a\n2\n"})[0] == 0  # the table alone
    assert staged({"src/kanta/engine/x.py": "2"})[0] == 0  # code alone
    assert staged({"src/kanta/engine/data/new.tsv": "b\n", "src/kanta/engine/y.py": "1"})[0] == 0  # new table + reader

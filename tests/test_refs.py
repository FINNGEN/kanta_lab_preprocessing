"""kanta.refs on the awkward inputs real sources give: a web page instead of the file, THL's register with an unquoted
';' in a name, a file downloaded by hand where a gzipped one is stored. No network: urlopen is replaced."""
import gzip
import io

import pytest

from kanta import config
from kanta.refs import __main__ as refs_cli
from kanta.refs import sources

HEAD = "OrganizationId;LongName;LastModifiedDate\n"


def sote(*rows: str, gz: bool = True) -> bytes:
    data = (HEAD + "".join(r + "\n" for r in rows)).encode("iso-8859-1")
    return sources.gzip_bytes(data) if gz else data


class FakeResponse(io.BytesIO):
    def __init__(self, data: bytes, ctype: str):
        super().__init__(data)
        self.headers = {"Content-Type": ctype}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.mark.parametrize("data,ctype", [(b"<!DOCTYPE html><html>...", "text/plain"), (b"a;b\n", "text/html; charset=utf-8")])
def test_download_refuses_a_web_page(monkeypatch, data, ctype):
    monkeypatch.setattr(sources.urllib.request, "urlopen", lambda req, timeout: FakeResponse(data, ctype))
    with pytest.raises(ValueError, match="web page"):
        sources.download("https://example.org/page")


def test_download_returns_a_file(monkeypatch):
    monkeypatch.setattr(sources.urllib.request, "urlopen", lambda req, timeout: FakeResponse(b"a;b\n1;2\n", "text/plain"))
    assert sources.download("https://example.org/file.txt") == b"a;b\n1;2\n"


@pytest.mark.parametrize("url,sent", [
    ("https://raw.githubusercontent.com/FINNGEN/r/refs/heads/b/t.tsv", True),
    ("https://api.github.com/repos/FINNGEN/r/commits/b", True),
    ("http://api.github.com/repos/FINNGEN/r/commits/b", False),
    ("https://raw.githubusercontent.com.example.org/t.tsv", False),
    ("https://koodistopalvelu.kanta.fi/codeserver/x", False)])
def test_the_github_token_goes_to_github_only(monkeypatch, url, sent):
    asked = []
    monkeypatch.setenv("GITHUB_TOKEN", "t0ken")
    monkeypatch.setattr(sources.urllib.request, "urlopen",
                        lambda req, timeout: asked.append(req) or FakeResponse(b"a\n", "text/plain"))
    sources.download(url)
    assert asked[0].get_header("Authorization") == ("Bearer t0ken" if sent else None)
    assert "Authorization" not in asked[0].headers  # the headers a redirect copies


@pytest.mark.parametrize("token,hint", [("", "gh auth login"), ("t0ken", "may not have access")])
def test_a_github_404_says_what_to_do(monkeypatch, token, hint):
    def urlopen(req, timeout):
        raise sources.urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, None)
    monkeypatch.setattr(sources, "github_token", lambda: token)
    monkeypatch.setattr(sources.urllib.request, "urlopen", urlopen)
    with pytest.raises(sources.urllib.error.HTTPError, match=hint) as x:
        sources.download("https://raw.githubusercontent.com/FINNGEN/r/refs/heads/b/t.tsv")
    assert x.value.code == 404 and "t0ken" not in str(x.value)


def test_sote_diff_reads_rows_with_an_extra_field():
    """Two of THL's rows have an unquoted ';' in a name: read as csv.DictReader does, reported, not fatal."""
    old = sote("1.2.3;Unit A;2026-01-01", "1.2.4;Mottagning smärta; ÅH;2026-01-01")
    new = sote("1.2.3;Unit A;2026-06-01", "1.2.4;Mottagning smärta; ÅH;2026-06-01", "1.2.5;Unit C;2026-06-01")
    lines, changes = sources.diff_sote(old, new)
    assert set(changes["change"]) == {"NEW"} and len(changes) == 1  # the stamp column is ignored
    assert any("1 committed, 1 new" in line for line in lines)


def test_sote_diff_takes_plain_text_too():
    lines, changes = sources.diff_sote(sote("1.2.3;Unit A;x"), sote("1.2.3;Unit A;y", gz=False))
    assert len(changes) == 0


def test_gzip_bytes_is_deterministic():
    data = b"x;y\n" * 100
    assert sources.gzip_bytes(data) == sources.gzip_bytes(data)
    assert gzip.decompress(sources.gzip_bytes(data)) == data


@pytest.mark.parametrize("name,template", [
    ("harmonisation", config.HARMONISATION_TABLE_URL_TEMPLATE),
    ("injection", config.INJECTION_REPO_URL_TEMPLATE)])
def test_download_uses_the_source_it_reports(monkeypatch, name, template):
    """Without --branch: the lock's branch; with --branch: that one; nothing recorded: refused (pass --url). The URL
    downloaded is the URL printed and written to the lock."""
    got = []
    monkeypatch.setattr(sources, "download", lambda url, timeout=120: got.append(url) or b"x")
    entry = {"name": name, "source": template.format(branch="branch-x")}
    for opts, branch in (({}, "branch-x"), ({"branch": "branch-y"}, "branch-y")):
        data, url = refs_cli._download(name, entry, opts)
        assert got[-1] == url == template.format(branch=branch)
    with pytest.raises(SystemExit, match="no download URL in the lock"):
        refs_cli._download(name, dict(entry, source=""), {})


# --- GitHub sources: commit and injection settings ----------------------------------------------------------------

COMMIT = "a" * 40
INJ_URL = config.INJECTION_REPO_URL_TEMPLATE.format(branch="dev")
META_URL = f"https://raw.githubusercontent.com/FINNGEN/kanta_lab_injection/{COMMIT}/{sources.INJECTION_METADATA}"
RESULTS = b"TEST_NAME\tSUB_DIST\tUNIT\nb-eryt\tall\te12/l\n"
SETTINGS = {"min_count": 1000, "prevalence_threshold": 98, "min_subjects": 5}


def fake_github(monkeypatch, meta=None, missing=False):
    """download() answering GitHub's commit API and the injection metadata at COMMIT; returns the URLs asked for."""
    import json
    import urllib.error
    asked = []

    def download(url, timeout=120, headers=None):
        asked.append(url)
        if url.startswith("https://api.github.com/repos/FINNGEN/kanta_lab_injection/commits/"):
            assert headers == {"Accept": "application/vnd.github.sha"}
            return COMMIT.encode()
        if url == META_URL:
            if missing:
                raise urllib.error.HTTPError(url, 404, "Not Found", {}, None)
            return json.dumps(meta).encode()
        if url == INJ_URL:
            return RESULTS
        raise AssertionError(f"unexpected download {url}")
    monkeypatch.setattr(sources, "download", download)
    return asked


@pytest.mark.parametrize("url,path,expect", [
    (config.INJECTION_REPO_URL_TEMPLATE.format(branch="dev"), "data/injection_results.tsv",
     ("FINNGEN", "kanta_lab_injection", "dev")),
    (config.HARMONISATION_TABLE_URL_TEMPLATE.format(branch="kanta_v4_x"),
     "DATA/4_BuildHarmonisationTable/harmonisationTable.tsv", ("FINNGEN", "kanta_lab_harmonisation", "kanta_v4_x")),
    (f"https://raw.githubusercontent.com/FINNGEN/kanta_lab_injection/{COMMIT}/data/injection_results.tsv",
     "data/injection_results.tsv", ("FINNGEN", "kanta_lab_injection", COMMIT)),
    ("https://example.org/injection_results.tsv", "data/injection_results.tsv", None)])
def test_github_ref(url, path, expect):
    assert sources.github_ref(url, path) == expect


def test_injection_extra_reads_the_settings_at_the_commit(monkeypatch):
    sha = sources.hashlib.sha256(RESULTS).hexdigest()
    asked = fake_github(monkeypatch, {"results_sha256": sha, "settings": SETTINGS, "source": "release",
                                      "input_engine_run": "kanta_R15_x"})
    fields, lines = sources.SOURCES["injection"].extra({"name": "injection", "source": INJ_URL}, RESULTS)
    assert fields == {"commit": COMMIT, "settings": "min_count=1000;prevalence_threshold=98;min_subjects=5"}
    assert META_URL in asked  # read at the commit, not at the branch
    assert lock_mod().parse_settings(fields["settings"]) == {k: str(v) for k, v in SETTINGS.items()}


def test_injection_extra_refuses_metadata_of_another_file(monkeypatch):
    fake_github(monkeypatch, {"results_sha256": "0" * 64, "settings": SETTINGS})
    with pytest.raises(ValueError, match="describes another file"):
        sources.SOURCES["injection"].extra({"name": "injection", "source": INJ_URL}, RESULTS)


def test_injection_extra_without_metadata(monkeypatch):
    fake_github(monkeypatch, missing=True)
    fields, lines = sources.SOURCES["injection"].extra({"name": "injection", "source": INJ_URL}, RESULTS)
    assert fields == {"commit": COMMIT, "settings": ""} and any("no data/injection_metadata.json" in x for x in lines)


def test_extra_of_a_url_not_on_github():
    fields, lines = sources.SOURCES["injection"].extra({"name": "injection", "source": "https://example.org/x.tsv"}, b"")
    assert fields == {"commit": "", "settings": ""}


def lock_mod():
    from kanta.refs import lock
    return lock


def test_fetch_records_commit_and_settings(monkeypatch, tmp_path):
    """fetch writes the file and a lock row with the commit and settings (on copies in tmp_path)."""
    L = lock_mod()
    sha = sources.hashlib.sha256(RESULTS).hexdigest()
    fake_github(monkeypatch, {"results_sha256": sha, "settings": SETTINGS})
    lock_file, data = tmp_path / "refs.lock.tsv", tmp_path / "injection_results.tsv"
    data.write_bytes(b"TEST_NAME\tSUB_DIST\tUNIT\n")
    # an old lock, without the commit and settings columns
    lock_file.write_text("name\tpath\tsource\tsha256\tfetched\tfreeze_after\n"
                         f"injection\t{data}\t{INJ_URL}\t{L.sha256(data)}\t2026-01-01\t\n")
    monkeypatch.setattr(config, "REFS_LOCK_FILE", lock_file)
    monkeypatch.setattr(L, "file_of", lambda entry: data)
    assert L.read_lock()["injection"]["commit"] == ""
    assert refs_cli.main(["fetch", "injection"]) == 0
    row = L.read_lock()["injection"]
    assert data.read_bytes() == RESULTS and row["sha256"] == sha
    assert row["commit"] == COMMIT and row["settings"] == "min_count=1000;prevalence_threshold=98;min_subjects=5"
    assert lock_file.read_text().splitlines()[0].split("\t") == L.FIELDS


# --- release freezes: the chain thl -> injection -> harmonisation, and the coding tables ----------------------------

def freeze_lock(monkeypatch, tmp_path, **dates):
    """A lock in tmp_path with a row for every source (no files), freeze dates as given; a table edited here
    (unit_mapping) points at the real table (only read). Returns the lock module."""
    L = lock_mod()
    rows = {n: dict.fromkeys(L.FIELDS, "") | {"name": n, "path": f"{n}.tsv", "frozen_from": dates.get(n, "")}
            for n in sources.SOURCES}
    for n in rows:
        if sources.SOURCES[n].internal:
            rows[n] |= {"source": L.INTERNAL_SOURCE, "path": refs_cli._entry(n, {})["path"]}
    lock_file = tmp_path / "refs.lock.tsv"
    L.write_lock(rows, lock_file)
    monkeypatch.setattr(config, "REFS_LOCK_FILE", lock_file)
    return L


def scratch_unit_mapping(monkeypatch, tmp_path, L):
    """unit_mapping as a scratch file in tmp_path, its lock row pointing there."""
    table = tmp_path / "unit_mapping.txt"
    table.write_text("OLD_UNIT\tMEASUREMENT_UNIT\tSOURCE\tNOTES\nmmol\tmmol/l\tmanual\t\n")
    monkeypatch.setattr(config, "UNIT_MAP_FILE", table)
    monkeypatch.setattr(L, "PACKAGE_DIR", tmp_path)
    rows = L.read_lock()
    rows["unit_mapping"]["path"] = table.name
    L.write_lock(rows, config.REFS_LOCK_FILE)
    return table


def freezes(L):
    return {n: e["frozen_from"] for n, e in L.read_lock().items()}


def chain(L):
    got = freezes(L)
    return [got.get(n, "") for n in sources.CHAIN_NAMES]  # thl, unit_mapping, injection, harmonisation


def test_every_source_freezes_in_one_unit():
    names = [*sources.CHAIN_NAMES, *sources.CODING, *sources.ALONE]
    assert sorted(names) == sorted(sources.SOURCES)
    first = {*sources.CHAIN[0], *sources.CODING, *sources.ALONE}  # step 1 of a release: all but the injection and mapping
    assert set(lock_mod().BEFORE_SUMMARIES) == first


def test_freezing_a_step_freezes_the_steps_before_it(monkeypatch, tmp_path):
    L = freeze_lock(monkeypatch, tmp_path)
    assert refs_cli.main(["freeze", "injection", "2027-01-10"]) == 0
    assert chain(L) == ["2027-01-10", "2027-01-10", "2027-01-10", ""]  # thl and unit_mapping: the step before
    assert not any(freezes(L)[n] for n in sources.CODING)  # the coding tables float
    assert refs_cli.main(["freeze", "harmonisation", "2027-01-20"]) == 0
    assert refs_cli.main(["freeze", "unit_mapping", "2027-01-05"]) == 0  # earlier: only its step moves
    assert chain(L) == ["2027-01-05", "2027-01-05", "2027-01-10", "2027-01-20"]
    assert refs_cli.main(["freeze", "harmonisation", "2027-01-01"]) == 0  # pulls the earlier steps down with it
    assert chain(L) == ["2027-01-01"] * 4
    assert refs_cli.freeze_problems(L.read_lock()) == []


def test_a_step_cant_move_past_a_later_one(monkeypatch, tmp_path):
    L = freeze_lock(monkeypatch, tmp_path, thl="2027-01-05", unit_mapping="2027-01-05", injection="2027-01-10",
                    harmonisation="2027-01-20")
    with pytest.raises(SystemExit, match="can't freeze after injection"):
        refs_cli.main(["freeze", "thl", "2027-01-15"])
    assert chain(L)[:2] == ["2027-01-05"] * 2
    # --next-release moves the step and every step after it
    assert refs_cli.main(["freeze", "thl", "2027-03-01", "--next-release"]) == 0
    assert chain(L) == ["2027-03-01"] * 4
    # a later step can move later on its own (lifting its freeze)
    assert refs_cli.main(["freeze", "harmonisation", "2027-04-01"]) == 0
    assert chain(L) == ["2027-03-01"] * 3 + ["2027-04-01"]


def test_verify_stops_on_a_source_missing_from_the_lock(monkeypatch, tmp_path, capsys):
    """The lock is the list of sources: a source without a row fails verify."""
    L = freeze_lock(monkeypatch, tmp_path)
    rows = L.read_lock()
    del rows["harmonisation"]
    L.write_lock(rows, config.REFS_LOCK_FILE)
    monkeypatch.setattr(refs_cli.L, "problems", lambda *a, **k: [])  # no files here
    monkeypatch.setattr(refs_cli, "stale_built", lambda lock: [])
    assert refs_cli.main(["verify", "--brief"]) == 1
    assert "STOP  harmonisation: not in the refs lock" in capsys.readouterr().out


def test_the_coding_tables_freeze_together_and_alone(monkeypatch, tmp_path):
    L = freeze_lock(monkeypatch, tmp_path)
    assert refs_cli.main(["freeze", "coding", "2027-02-01"]) == 0
    got = freezes(L)
    assert {got[n] for n in sources.CODING} == {"2027-02-01"} and not any(chain(L))
    assert got["unit_mapping"] == ""  # in the lock, not frozen


def test_unit_mapping_is_pinned_only_while_frozen(monkeypatch, tmp_path):
    """unit_mapping is edited here: freeze records its sha256; an edit in a freeze fails verify until recorded with
    fetch --hotfix; before its freeze date it isn't checked."""
    L = freeze_lock(monkeypatch, tmp_path)
    table = scratch_unit_mapping(monkeypatch, tmp_path, L)
    assert refs_cli.main(["freeze", "unit_mapping", "2026-01-01"]) == 0  # in the past: frozen now
    row = L.read_lock()["unit_mapping"]
    assert row["source"] == L.INTERNAL_SOURCE and row["sha256"] == L.sha256(table)
    assert freezes(L)["thl"] == "2026-01-01"  # the same step
    assert L.problems(["unit_mapping"]) == []
    table.write_text(table.read_text() + "umol\tumol/l\tmanual\t\n")
    assert L.problems(["unit_mapping"])  # an edit in a freeze
    with pytest.raises(SystemExit, match="frozen since 2026-01-01"):
        refs_cli.main(["fetch", "unit_mapping", "--show", "0"])
    assert refs_cli.main(["fetch", "unit_mapping", "--hotfix", "umol typo", "--show", "0"]) == 0
    row = L.read_lock()["unit_mapping"]
    assert row["sha256"] == L.sha256(table) and row["note"].endswith(": umol typo")
    assert L.problems(["unit_mapping"]) == []
    # lifted (a later date): edits are free again
    for step in ("harmonisation", "injection", "unit_mapping"):
        assert refs_cli.main(["freeze", step, "2099-01-01"]) == 0
    table.write_text(table.read_text() + "x\tNA\tmanual\t\n")
    assert L.problems(["unit_mapping"]) == []


def test_unit_mapping_scheduled_freeze_is_recorded_on_its_day(monkeypatch, tmp_path):
    """A later freeze date records no sha256: edits stay free until then; on the day verify asks for the freeze command,
    which records the file as it is; after that an edit fails verify."""
    import datetime

    def on(day):
        class Day(datetime.date):
            @classmethod
            def today(cls):
                return cls.fromisoformat(day)
        monkeypatch.setattr(L, "date", Day)
        monkeypatch.setattr(refs_cli, "date", Day)

    L = freeze_lock(monkeypatch, tmp_path)
    table = scratch_unit_mapping(monkeypatch, tmp_path, L)
    on("2027-01-10")
    assert refs_cli.main(["freeze", "thl", "2027-03-01", "--next-release"]) == 0
    assert L.read_lock()["unit_mapping"]["sha256"] == ""  # nothing pinned before the date
    table.write_text(table.read_text() + "umol\tumol/l\tmanual\t\n")
    assert L.problems(["unit_mapping"]) == []  # edits are free
    on("2027-03-01")
    (msg,) = L.problems(["unit_mapping"])
    assert "content isn't recorded yet" in msg and "freeze unit_mapping 2027-03-01" in msg
    assert refs_cli.main(["freeze", "unit_mapping", "2027-03-01"]) == 0  # same date: records the file
    assert L.read_lock()["unit_mapping"]["sha256"] == L.sha256(table) and L.problems(["unit_mapping"]) == []
    table.write_text(table.read_text() + "x\tNA\tmanual\t\n")
    (msg,) = L.problems(["unit_mapping"])
    assert "changed during its freeze" in msg and "--hotfix" in msg


def test_posneg_freezes_alone_and_only_without_leftovers(monkeypatch, tmp_path, capsys):
    """Its own freeze unit, pinned like unit_mapping; refused while a gone text (NA counts) waits for an answer."""
    L = freeze_lock(monkeypatch, tmp_path)
    table = tmp_path / "pos_text_mapping.tsv"
    head = "MEASUREMENT_FREE_TEXT\textracted::IS_POS\tDECIDED\tTESTS\tCOUNT\tNpeople\tNOTES\n"
    done = head + "NEGAT\t0\t1\tu-prot\t90\t80\tNA\n+-\tNA\t0\tu-prot\t9\t8\tNA\n"  # an undecided text is fine
    table.write_text(done + "Lausunto: NEGAT Turku\t0\t1\tNA\tNA\tNA\tNA\n")
    monkeypatch.setattr(config, "POS_TEXT_MAP_FILE", table)
    monkeypatch.setattr(L, "PACKAGE_DIR", tmp_path)
    rows = L.read_lock()
    del rows["posneg"]  # the first freeze adds its row
    L.write_lock(rows, config.REFS_LOCK_FILE)
    monkeypatch.setattr(sources.SOURCES["posneg"], "file", table)
    before = config.REFS_LOCK_FILE.read_bytes()
    with pytest.raises(SystemExit, match="(?s)1 gone text.*Lausunto: NEGAT Turku.*Nothing frozen"):
        refs_cli.main(["freeze", "posneg", "2026-01-01"])
    assert config.REFS_LOCK_FILE.read_bytes() == before
    table.write_text(done)
    assert refs_cli.main(["freeze", "posneg", "2026-01-01"]) == 0
    row = L.read_lock()["posneg"]
    assert (row["source"], row["sha256"], row["frozen_from"]) == (L.INTERNAL_SOURCE, L.sha256(table), "2026-01-01")
    assert {n for n, d in freezes(L).items() if d} == {"posneg"}
    table.write_text(done.replace("NEGAT\t0", "NEGAT\t1"))
    assert "changed during its freeze" in L.problems(["posneg"])[0]
    with pytest.raises(SystemExit, match="(?s)1 gone text.*Nothing recorded"):  # nor does a hotfix record one
        table.write_text(done + "Lausunto: NEGAT Turku\t0\t1\tNA\tNA\tNA\tNA\n")
        refs_cli.main(["fetch", "posneg", "--hotfix", "a fix"])
    refs_cli.main(["verify", "--brief"])
    assert "  posneg  2026-01-01 (frozen)" in capsys.readouterr().out
    assert refs_cli.main(["freeze", "posneg", "2099-01-01"]) == 0  # lifted: edits are free
    assert L.problems(["posneg"]) == []


def test_freeze_refuses_a_bad_date(monkeypatch, tmp_path):
    freeze_lock(monkeypatch, tmp_path)
    with pytest.raises(SystemExit):
        refs_cli.main(["freeze", "thl", "2027-13-01"])


def test_freeze_problems_of_a_hand_edited_lock(monkeypatch, tmp_path):
    L = freeze_lock(monkeypatch, tmp_path, injection="2027-01-10", harmonisation="2027-01-05", sote="2027-01-01",
                    unit_mapping="2027-01-01")
    got = refs_cli.freeze_problems(L.read_lock())
    assert any(p.startswith("thl (freeze none) freezes after injection") for p in got)
    assert any(p.startswith("injection (freeze 2027-01-10) freezes after harmonisation") for p in got)
    assert any("coding tables have different freeze dates" for p in got)
    assert any("files of step thl, unit_mapping have different freeze dates" for p in got)
    assert refs_cli.main(["verify"]) == 1


def test_brief_verify_is_verify_without_the_file_listing(monkeypatch, tmp_path, capsys):
    freeze_lock(monkeypatch, tmp_path, thl="2027-01-01", unit_mapping="2027-01-01")  # no files: every one mismatches
    code = refs_cli.main(["verify"])
    full = capsys.readouterr().out
    assert refs_cli.main(["verify", "--brief"]) == code == 1
    brief = capsys.readouterr().out.splitlines()
    assert brief[0].startswith("freezes") and brief[-1] == "refs lock: MISMATCH"
    assert [x for x in full.splitlines() if x.startswith(("STOP", "ACT"))] == \
        [x for x in brief if x.startswith(("STOP", "ACT"))]
    assert not any(x.startswith("thl ") for x in brief), "the file listing is left out"


def test_a_freeze_holds_from_its_date():
    """The date is the first frozen day: a freeze dated today holds at once."""
    assert refs_cli.is_frozen({"frozen_from": "2026-12-17"}, "2026-12-17")
    assert not refs_cli.is_frozen({"frozen_from": "2026-12-17"}, "2026-12-16")
    assert not refs_cli.is_frozen({"frozen_from": ""}, "2026-12-17")


def test_stale_steps():
    lock = {n: {"fetched": d} for n, d in (("thl", "2026-12-20"), ("injection", "2026-12-15"),
                                           ("harmonisation", "2026-12-16"))}
    assert refs_cli.stale_steps(lock) == ["injection may be stale: thl was fetched on 2026-12-20, after injection "
                                          "(2026-12-15)"]
    lock["injection"]["fetched"] = "2026-12-20"  # same day: not flagged
    assert len(refs_cli.stale_steps(lock)) == 1 and refs_cli.stale_steps(lock)[0].startswith("harmonisation")


def test_fetch_of_a_frozen_file_needs_a_hotfix_reason(monkeypatch, tmp_path):
    """After its freeze date fetch refuses; --hotfix REASON fetches anyway, keeps the freeze date and records why; a
    later plain fetch clears the note."""
    L = lock_mod()
    sha = sources.hashlib.sha256(RESULTS).hexdigest()
    fake_github(monkeypatch, {"results_sha256": sha, "settings": SETTINGS})
    lock_file, data = tmp_path / "refs.lock.tsv", tmp_path / "injection_results.tsv"
    data.write_bytes(b"TEST_NAME\tSUB_DIST\tUNIT\n")
    row = dict.fromkeys(L.FIELDS, "") | {"name": "injection", "path": str(data), "source": INJ_URL,
                                         "sha256": L.sha256(data), "frozen_from": "2026-01-01"}
    L.write_lock({"injection": row}, lock_file)
    monkeypatch.setattr(config, "REFS_LOCK_FILE", lock_file)
    monkeypatch.setattr(L, "file_of", lambda entry: data)
    with pytest.raises(SystemExit, match="frozen since 2026-01-01"):
        refs_cli.main(["fetch", "injection"])
    assert data.read_bytes() != RESULTS
    assert refs_cli.main(["fetch", "injection", "--hotfix", "unit typo in b-eryt", "--show", "0"]) == 0
    got = L.read_lock()["injection"]
    assert data.read_bytes() == RESULTS and got["frozen_from"] == "2026-01-01"
    assert got["note"].startswith("hotfix ") and got["note"].endswith(": unit typo in b-eryt")
    assert refs_cli.main(["freeze", "injection", "2099-01-01"]) == 0  # lifted: no hotfix needed, or allowed
    with pytest.raises(SystemExit, match="isn't frozen"):
        refs_cli.main(["fetch", "injection", "--hotfix", "x"])
    assert refs_cli.main(["fetch", "injection", "--show", "0"]) == 0
    assert L.read_lock()["injection"]["note"] == ""


def test_fetch_refuses_when_a_table_built_from_it_is_frozen(monkeypatch, tmp_path):
    """A hand-edited lock: org_codes frozen, sote not. fetch sote would rebuild org_codes, so it refuses before it
    downloads or writes anything: lock unchanged."""
    freeze_lock(monkeypatch, tmp_path, org_codes="2026-01-01")
    before = config.REFS_LOCK_FILE.read_bytes()
    monkeypatch.setattr(refs_cli, "_download", lambda *a, **k: pytest.fail("downloaded before refusing"))
    with pytest.raises(SystemExit, match="org_codes .built from sote. is frozen since 2026-01-01"):
        refs_cli.main(["fetch", "sote"])
    assert config.REFS_LOCK_FILE.read_bytes() == before


# --- the upstream check: frozen files skipped, three results ----------------------------------------------------

def upstream_lock(today, **dates):
    """Lock rows for injection, harmonisation, thl, with freeze dates; is_frozen against `today`."""
    return {n: {"name": n, "path": f"{n}.tsv", "source": "", "sha256": "", "frozen_from": dates.get(n, ""),
                "fetched": "", "commit": "", "settings": "", "note": ""} for n in ("injection", "harmonisation", "thl")}


def test_upstream_skips_frozen_files_and_names_the_decision(monkeypatch):
    import datetime
    monkeypatch.setattr(refs_cli, "date", type("Day", (datetime.date,), {"today": classmethod(
        lambda cls: datetime.date(2027, 1, 10))}))
    monkeypatch.setattr(refs_cli, "is_frozen", lambda e, today=None: bool(e["frozen_from"]) and "2027-01-10" >= e["frozen_from"])
    monkeypatch.setattr(refs_cli, "_compare", lambda name, e, opts, show: ("changed", [], "10 rows (was 9): NEW 1"))
    lock = upstream_lock("2027-01-10", injection="2027-01-01", harmonisation="2027-02-01")
    out = []
    got = refs_cli.upstream(lock, out=out.append)
    assert got == {"injection": "frozen", "harmonisation": "changed", "thl": "changed"}
    text = "\n".join(out)
    table = {line.split()[0]: " ".join(line.split()[1:]) for line in out if line.split()[:1] in (
        ["injection"], ["harmonisation"], ["thl"])}  # the table's rows, spacing collapsed
    assert table["injection"] == "2027-01-01 not checked (frozen; --include-frozen compares it)"
    assert table["harmonisation"] == "from 2027-02-01 CHANGED 10 rows (was 9): NEW 1"
    assert table["thl"] == "no CHANGED 10 rows (was 9): NEW 1"
    assert text.index("table  ") < text.index("ACT   harmonisation")  # the decisions come after the table
    assert "ACT   harmonisation: CHANGED since the lock; freezes on 2027-02-01: take it before then" in text
    assert "ACT   thl: CHANGED since the lock: take it with python -m kanta.refs fetch thl" in text
    # naming a frozen file, or --include-frozen, compares it: a change is for the next release
    out.clear()
    assert refs_cli.upstream(lock, ["injection"], out=out.append) == {"injection": "changed"}
    assert "INFO  injection: CHANGED since the lock; frozen since 2027-01-01: for the next release" in out


def test_upstream_a_failed_download_is_not_compared_never_same(monkeypatch):
    def offline(name, e, opts):
        raise OSError("Name or service not known")
    monkeypatch.setattr(refs_cli, "_download", offline)
    out = []
    got = refs_cli.upstream(upstream_lock("2027-01-10"), ["thl"], out=out.append)
    assert got == {"thl": "not compared"}
    assert any("could not download" in line and "Name or service not known" in line for line in out)
    assert out[-1] == "upstream: 1 not compared"


def test_the_engine_stops_on_a_table_without_a_lock_row(monkeypatch):
    """The committed lock covers every table the engine takes from outside; a lost row stops the run, not only verify."""
    from pathlib import Path

    from kanta import engine
    from kanta.refs import lock as L
    lock = L.read_lock()
    pinned = {n for n, e in lock.items() if e["path"].startswith("engine/data/")}
    assert set(engine.check_pinned_tables()) == pinned
    for name in pinned:
        monkeypatch.setattr(L, "read_lock", lambda *a, _n=name: {k: v for k, v in lock.items() if k != _n})
        with pytest.raises(RuntimeError, match=Path(lock[name]["path"]).name):
            engine.check_pinned_tables()

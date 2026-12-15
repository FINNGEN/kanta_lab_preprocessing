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


@pytest.mark.parametrize("name,template,default", [
    ("harmonisation", config.HARMONISATION_TABLE_URL_TEMPLATE, config.DEFAULT_HARMONIZATION_BRANCH),
    ("injection", config.INJECTION_REPO_URL_TEMPLATE, config.DEFAULT_INJECTION_BRANCH)])
def test_download_uses_the_source_it_reports(monkeypatch, name, template, default):
    """Without --branch: the lock's branch, not the built-in default; with --branch: that one; nothing recorded: the
    default. The URL downloaded is the URL printed and written to the lock."""
    got = []
    monkeypatch.setattr(sources, "download", lambda url, timeout=120: got.append(url) or b"x")
    entry = {"name": name, "source": template.format(branch="branch-x")}
    for opts, branch in (({}, "branch-x"), ({"branch": "branch-y"}, "branch-y")):
        data, url = refs_cli._download(name, entry, opts)
        assert got[-1] == url == template.format(branch=branch)
    _, url = refs_cli._download(name, dict(entry, source=""), {})
    assert got[-1] == url == template.format(branch=default)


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
     "DATA/4_BuildHarmonisationTable/harmonisationTable.tsv", ("FINNGEN", "kanta_lab_harmonisation_public", "kanta_v4_x")),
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

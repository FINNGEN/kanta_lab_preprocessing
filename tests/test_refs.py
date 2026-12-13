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

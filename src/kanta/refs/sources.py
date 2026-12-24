"""The external reference files kanta.refs manages: where each comes from, how it is downloaded and stored, and how a
new download is compared with the committed copy (only what matters to the pipeline)."""

import csv
import gzip
import hashlib
import io
import json
import os
import re
import subprocess
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import numpy as np
import pandas as pd

from kanta import config
from kanta.refs import municipality, orgs
from kanta.refs.lock import format_settings, gzip_bytes

USER_AGENT = "kanta-lab-preprocessing/refs"


GITHUB_HOSTS = ("raw.githubusercontent.com", "api.github.com")  # the only hosts the GitHub token is sent to


def github_token() -> str:
    """GITHUB_TOKEN, else the login of the gh command line, else "" (public files download without one)."""
    if os.environ.get("GITHUB_TOKEN"):
        return os.environ["GITHUB_TOKEN"]
    try:
        r = subprocess.run(["gh", "auth", "token"], capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired):  # no gh here
        return ""
    return r.stdout.strip() if r.returncode == 0 else ""


def download(url: str, timeout: float = 120, headers: dict | None = None) -> bytes:
    """The file at url. From GitHub with github_token(), if there is one: a private repository answers 404 without."""
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, **(headers or {})})
    parts = urllib.parse.urlsplit(url)
    github = parts.scheme == "https" and parts.hostname in GITHUB_HOSTS
    token = github_token() if github else ""
    if token:
        req.add_unredirected_header("Authorization", f"Bearer {token}")  # not passed on to another host
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data, ctype = r.read(), r.headers.get("Content-Type", "")
    except urllib.error.HTTPError as x:
        if not github or x.code not in (401, 404):
            raise
        hint = ("the GitHub login used may not have access to it" if token else
                "a private repository needs a login: `gh auth login`, or set GITHUB_TOKEN")
        raise urllib.error.HTTPError(url, x.code, f"{x.reason} (wrong address or branch, or {hint})", x.headers,
                                     None) from None
    if "text/html" in ctype or data.lstrip()[:15].lower().startswith((b"<!doctype html", b"<html")):
        raise ValueError(f"{url} returned a web page, not the file: give the file's own download link (--url), "
                         "or download it by hand and use --from-file")
    return data


def _tsv(data: bytes, **kw) -> pd.DataFrame:
    return pd.read_csv(io.BytesIO(data), sep="\t", dtype=str, keep_default_na=False, **kw)


def keyed_diff(old: pd.DataFrame, new: pd.DataFrame, key: list[str], ignore=()) -> tuple[list[str], pd.DataFrame]:
    """Rows added / removed / changed between two tables, by `key`, leaving out the `ignore` columns. Returns summary
    lines and a table of the changes (key, change, columns changed)."""
    cols = [c for c in new.columns if c in old.columns and c not in ignore and c not in key]
    lines = []
    added_cols, dropped_cols = sorted(set(new.columns) - set(old.columns)), sorted(set(old.columns) - set(new.columns))
    if added_cols or dropped_cols:
        lines.append(f"columns added {added_cols}, removed {dropped_cols}")
    o, n = old.drop_duplicates(key).set_index(key), new.drop_duplicates(key).set_index(key)
    added, removed = n.index.difference(o.index), o.index.difference(n.index)
    both = n.index.intersection(o.index)
    rows = [(k, "NEW", "") for k in added] + [(k, "REMOVED", "") for k in removed]
    if len(both) and cols:
        a, b = o.loc[both, cols], n.loc[both, cols]
        neq = a.ne(b).to_numpy()  # one pass over the cells (a per-cell lookup took minutes on the SOTE register)
        hit, names = neq.any(axis=1), np.array(cols)
        rows += [(k, "CHANGED", ",".join(names[m])) for k, m in zip(a.index[hit], neq[hit])]
    changes = pd.DataFrame(rows, columns=["key", "change", "columns"])
    counts = changes["change"].value_counts().to_dict()
    lines.append(f"{len(n):,} rows (was {len(o):,}): {counts or 'no change'}"
                 + (f" (ignoring {', '.join(ignore)})" if ignore else ""))
    if counts.get("CHANGED"):
        by_col = changes.loc[changes["change"] == "CHANGED", "columns"].str.split(",").explode().value_counts()
        lines.append("changed columns: " + ", ".join(f"{c} {n}" for c, n in by_col.items()))
    return lines, changes


# --- THL lab code list -------------------------------------------------------------------------------------------

def read_thl_map(data: bytes) -> dict[str, str]:
    from kanta.engine.reference_data import read_thl_lab_map
    return read_thl_lab_map(io.BytesIO(data))


def thl_map_changes(old: dict[str, str], new: dict[str, str]) -> pd.DataFrame:
    """The codes whose test name differs between two THL maps: code, old, new ("" when absent), change (NEW /
    REMOVED / CHANGED)."""
    rows = [(c, old.get(c, ""), new.get(c, ""), "NEW" if c not in old else "REMOVED" if c not in new else "CHANGED")
            for c in sorted(old.keys() | new.keys(), key=lambda c: (len(c), c)) if old.get(c) != new.get(c)]
    return pd.DataFrame(rows, columns=["code", "old", "new", "change"])


def known_test_names() -> tuple[set[str], set[str] | None]:
    """The test names of the harmonisation table, and of the published summaries (None when the file isn't there)."""
    harm = set(pd.read_csv(config.HARMONISATION_TABLE_FILE, sep="\t", usecols=["TEST_NAME"], dtype=str,
                           keep_default_na=False)["TEST_NAME"])
    summ = None
    if config.SUMMARY_TEST_FILE.exists():
        summ = set(pd.read_csv(config.SUMMARY_TEST_FILE, sep="\t", usecols=["TEST_NAME"], dtype=str,
                               keep_default_na=False)["TEST_NAME"])
    return harm, summ


def diff_thl(old: bytes, new: bytes) -> tuple[list[str], pd.DataFrame]:
    """Only code -> test name (abbreviation) matters; THL often edits dates and descriptions alone. Changes whose old
    or new name is a known test name are marked: they would change test names in our data."""
    changes = thl_map_changes(read_thl_map(old), read_thl_map(new))
    if changes.empty:
        return ["same code -> test name mapping"], changes
    harm, summ = known_test_names()
    names = lambda r: {x for x in (r.old, r.new) if x}  # noqa: E731
    changes["in_harmonisation"] = [bool(names(r) & harm) for r in changes.itertuples()]
    changes["in_summaries"] = [bool(names(r) & summ) if summ is not None else None for r in changes.itertuples()]
    known = changes["in_harmonisation"] | changes["in_summaries"].fillna(False).astype(bool)
    lines = [f"code -> test name changes: {changes['change'].value_counts().to_dict()}; "
             f"{int(known.sum())} touch test names in the harmonisation table"
             + (" or the summaries" if summ is not None else " (no summaries file here)")]
    return lines, changes


# --- the other files ---------------------------------------------------------------------------------------------

def diff_injection(old: bytes, new: bytes):
    return keyed_diff(_tsv(old), _tsv(new), ["TEST_NAME", "SUB_DIST"])


def diff_harmonisation(old: bytes, new: bytes):
    return keyed_diff(_tsv(old), _tsv(new), ["TEST_NAME", "MEASUREMENT_UNIT"])


SOTE_IGNORE = ("LastModifiedDate", "LastModifiedBy")


def diff_sote(old: bytes, new: bytes):
    """Units added or removed, and changes in hierarchy, dates, sector, municipality, Y-tunnus...; THL's modification
    stamps change on every export and are ignored."""
    def read(b):
        """As its reader (kanta.refs.orgs: csv.DictReader) sees it: a row with more fields than the header
        (an unquoted ';' in a name: THL's export has a few) keeps its first ones, a shorter row is padded."""
        b = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        rows = list(csv.reader(io.StringIO(b.decode("iso-8859-1")), delimiter=";"))
        head, body = rows[0], [r for r in rows[1:] if r]
        k = len(head)
        df = pd.DataFrame([(r + [""] * k)[:k] for r in body], columns=head)
        return df, sum(len(r) != k for r in body)
    (o, o_bad), (n, n_bad) = read(old), read(new)
    lines, changes = keyed_diff(o, n, ["OrganizationId"], ignore=SOTE_IGNORE)
    if o_bad or n_bad:
        lines.append(f"rows whose field count differs from the header (unquoted ';' in a name): {o_bad} committed, "
                     f"{n_bad} new; read as kanta.refs.orgs reads them")
    return lines, changes


def diff_municipality(old: bytes, new: bytes):
    return keyed_diff(_tsv(old), _tsv(new), ["MunicipalityCode"])


def diff_unit_mapping(old: bytes, new: bytes):
    return keyed_diff(_tsv(old), _tsv(new), ["OLD_UNIT"])


def diff_posneg(old: bytes, new: bytes):
    return keyed_diff(_tsv(old), _tsv(new), ["MEASUREMENT_FREE_TEXT"], ignore=("TESTS", "COUNT", "Npeople"))


def posneg_leftovers(table: bytes) -> list[str]:
    """Why the pos/neg table can't be frozen: texts gone from the last tally (NA counts) that were kept because a
    changed text looks like them and nobody has answered whether it takes their value (/update-posneg)."""
    df = _tsv(table)
    left = df[df["COUNT"] == "NA"]
    if left.empty:
        return []
    return [f"{len(left)} gone text(s) still wait for an answer:",
            *(f"  {v}  {t[:100]}" for t, v in left[["MEASUREMENT_FREE_TEXT", "extracted::IS_POS"]].values[:20]),
            *([f"  ... {len(left) - 20} more"] if len(left) > 20 else []),
            "finish /update-posneg, or drop them (its --drop-gone)"]


def diff_org_codes(old: bytes, new: bytes):
    """Organisation codes added or removed, and changes in name, maakunta, how...; what the engine would name
    differently. The committed file may not exist yet (old empty)."""
    read = lambda b: _tsv(gzip.decompress(b)) if b else pd.DataFrame(columns=["code"])  # noqa: E731
    o, n = read(old), read(new)
    lines, changes = keyed_diff(o, n, ["code"])
    hit = changes[changes["change"] != "REMOVED"]["key"]
    if len(hit) and len(o):  # show what the engine sees: name and maakunta, old -> new
        oi, ni = o.set_index("code"), n.set_index("code")
        for col in ("org_name", "maakunta"):
            changes[f"{col}_old"] = changes["key"].map(oi[col]).fillna("")
            changes[f"{col}_new"] = changes["key"].map(ni[col]).fillna("")
    return lines, changes


# --- GitHub sources: the commit a download came from, and the injection settings -----------------------------------

_RAW = r"^https://raw\.githubusercontent\.com/(?P<owner>[^/]+)/(?P<repo>[^/]+)/(?:refs/heads/)?(?P<ref>.+)/{path}$"
INJECTION_METADATA = "data/injection_metadata.json"


def github_ref(url: str, repo_path: str) -> tuple[str, str, str] | None:
    """(owner, repo, branch or commit) of a raw.githubusercontent.com URL of repo_path, else None."""
    m = re.match(_RAW.format(path=re.escape(repo_path)), url or "")
    return (m["owner"], m["repo"], m["ref"]) if m else None


def github_commit(owner: str, repo: str, ref: str) -> str:
    """The commit a branch (or commit) points to now, from GitHub's API."""
    sha = download(f"https://api.github.com/repos/{owner}/{repo}/commits/{ref}", timeout=30,
                   headers={"Accept": "application/vnd.github.sha"}).decode().strip()
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError(f"GitHub returned no commit for {owner}/{repo}@{ref}")
    return sha


def github_extra(repo_path: str, metadata: str | None = None) -> Callable:
    """Extra lock fields of a file downloaded from GitHub: the commit its branch points to and, with `metadata` (a
    json in the same repo that describes the file: injection_metadata.json), the settings it was made with. The
    metadata is read at that commit and must name the downloaded file by its sha256, so a push between the two
    downloads can't pair a file with another file's settings."""
    def extra(entry: dict, data: bytes) -> tuple[dict, list[str]]:
        ref = github_ref(entry["source"], repo_path)
        if ref is None:
            return {"commit": "", "settings": ""}, [f"not a GitHub raw URL of {repo_path}: commit and settings left empty"]
        owner, repo, branch = ref
        commit = github_commit(owner, repo, branch)
        lines = [f"commit {commit} ({owner}/{repo}@{branch})"]
        if metadata is None:
            return {"commit": commit}, lines
        url = f"https://raw.githubusercontent.com/{owner}/{repo}/{commit}/{metadata}"
        try:
            meta = json.loads(download(url, timeout=30))
        except urllib.error.HTTPError as x:
            if x.code != 404:
                raise
            return {"commit": commit, "settings": ""}, lines + [f"WARNING: no {metadata} at that commit: settings empty"]
        sha = hashlib.sha256(data).hexdigest()
        if meta.get("results_sha256") != sha:
            raise ValueError(f"{metadata} at {commit[:12]} describes another file (results_sha256 "
                             f"{str(meta.get('results_sha256'))[:12]}…, downloaded {sha[:12]}…): fetch again")
        settings = meta.get("settings") or {}
        text = format_settings(settings)
        note = f" ({meta.get('source')}, from {meta.get('input_engine_run')})" if meta.get("source") else ""
        return {"commit": commit, "settings": text}, lines + [f"settings {text}{note}"]
    return extra


@dataclass
class Source:
    describe: str
    # where the committed file lives (the lock's path column, relative to the kanta package)
    file: Path
    # (lock entry, options) -> the bytes to store
    get: Callable
    diff: Callable
    # after a fetch: what to do next
    then: str = ""
    # (lock entry with its resolved source, downloaded bytes) -> (more lock fields, lines to print)
    extra: Callable | None = None
    # a table built from other reference files, not downloaded: rebuilt whenever one of them is fetched
    built_from: tuple = ()
    # a table edited in this repo, not fetched (unit_mapping, posneg): in the lock only to be frozen, and checked against it
    # only while frozen; `fetch NAME --hotfix REASON` records an edit made in a freeze
    internal: bool = False
    # a table edited here: its bytes -> why it can't be frozen as it is (empty: it can)
    not_ready: Callable | None = None


def _url(entry, opts):
    url = opts.get("url") or entry.get("source")
    if not url or not url.startswith("http"):
        raise SystemExit(f"{entry['name']}: no download URL in the lock: pass --url")
    return url


# every fetcher downloads the entry's resolved source (refs/__main__.py _source_url: --url, --branch, the lock's
# source), so what is downloaded is what gets printed and recorded in the lock
SOURCES = {
    "injection": Source(
        "unit-injection results of FINNGEN/kanta_lab_injection (data/injection_results.tsv)",
        config.INJECTION_RESULTS_FILE, lambda e, o: download(_url(e, o)), diff_injection,
        then="run pytest and a synthetic engine run, then commit the file and the lock",
        extra=github_extra("data/injection_results.tsv", INJECTION_METADATA)),
    "harmonisation": Source(
        "harmonisation table of FINNGEN/kanta_lab_harmonisation",
        config.HARMONISATION_TABLE_FILE, lambda e, o: download(_url(e, o)), diff_harmonisation,
        then="run pytest and a synthetic engine run, then commit the file and the lock",
        extra=github_extra("DATA/4_BuildHarmonisationTable/harmonisationTable.tsv")),
    "thl": Source(
        "THL's national lab code list (Laboratoriotutkimusnimikkeistö, test names of national codes)",
        config.THL_LAB_ID_ABBREVIATION_FILE, lambda e, o: download(_url(e, o)), diff_thl,
        then="test names can change: run pytest and a synthetic engine run, then commit"),
    "sote": Source(
        "THL's sote organisation register (OID 1.2.246.537.6.202), stored gzipped",
        config.SOTE_REGISTER_FILE, lambda e, o: gzip_bytes(download(_url(e, o))), diff_sote,
        then="org_codes.tsv.gz was rebuilt from it: run pytest and a synthetic engine run, then commit the "
             "register, org_codes.tsv.gz and the lock"),
    "municipality_history": Source(
        "every municipality code since 1990 -> maakunta (Statistics Finland)",
        config.MUNICIPALITY_HISTORY_FILE, lambda e, o: municipality.history_tsv(_url(e, o)), diff_municipality,
        then="org_codes.tsv.gz was rebuilt from it: run pytest, then commit both files and the lock"),
    "unit_mapping": Source(
        "unit spelling -> clean unit, edited by hand (reviewed on a dry run: kanta.report.unit_review)",
        config.UNIT_MAP_FILE, lambda e, o: config.UNIT_MAP_FILE.read_bytes(), diff_unit_mapping, internal=True,
        then="the injection learns from the cleaned units: a new dry run and injection, then commit the file and "
             "the lock"),
    "posneg": Source(
        "free text -> positive / negative, reviewed with /update-posneg",
        config.POS_TEXT_MAP_FILE, lambda e, o: config.POS_TEXT_MAP_FILE.read_bytes(), diff_posneg, internal=True,
        not_ready=posneg_leftovers, then="commit the lock (and the file, when it changed)"),
    "org_codes": Source(
        "organisation code -> name and maakunta, built from sote and municipality_history (no download)",
        config.ORG_CODES_FILE, lambda e, o: orgs.build(), diff_org_codes, built_from=("sote", "municipality_history"),
        then="run pytest and a synthetic engine run, then commit the file and the lock"),
}

# Release freezes (python -m kanta.refs freeze; the lock's frozen_from column). The chain freezes step by step, in this
# order: the test names and cleaned units the injection learns from (THL's list names the national tests,
# unit_mapping cleans the units), then the injection results, keyed by test name, then the harmonisation table, built
# on the injected units. The files of a step freeze together. The coding tables (the organisation codes and what they
# are built from) stay out of the chain, all three on one date. The pos/neg table is keyed on the free text alone, so it
# depends on none of them: it freezes on its own, before the run whose summaries go to the OMOP mapping.
CHAIN = (("thl", "unit_mapping"), ("injection",), ("harmonisation",))
CODING = ("sote", "municipality_history", "org_codes")
ALONE = ("posneg",)
CHAIN_NAMES = tuple(n for step in CHAIN for n in step)
STEP = {n: i for i, step in enumerate(CHAIN) for n in step}  # name -> its step of the chain


def freeze_unit(name: str) -> str:
    """What `freeze` takes for a reference file: "coding" for a coding table, else its own name."""
    return "coding" if name in CODING else name


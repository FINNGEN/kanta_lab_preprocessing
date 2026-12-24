"""The refs lock (config.REFS_LOCK_FILE): one row per external reference file, with where it came from, its sha256, when
it was fetched, the first day fetch refuses to change it for the release (frozen_from, written by `python -m
kanta.refs freeze`), and for the files fetched from GitHub the commit they came from; for the injection results, the
settings they were made with (from the injection repo's data/injection_metadata.json at that commit, as
`key=value;...`); note: why a frozen file was fetched anyway (`fetch --hotfix REASON`), empty otherwise.

    name  path  source  sha256  fetched  frozen_from  commit  settings  note

`path` is relative to the kanta package. The engine and the learners only read the committed files: verify() checks
them against the lock, so a run can't use a file nobody fetched on purpose. A table edited in this repo (source
"internal": unit_mapping, posneg) has no outside source to pin: git keeps its versions. Its row is there to freeze it: it is
checked against the lock only from its freeze date on; its sha256 is recorded by `freeze` on or after that date (a later
date records nothing: the file can still change until then).
"""

import csv
import gzip
import hashlib
import io
from datetime import date
from pathlib import Path

from kanta import config

FIELDS = ["name", "path", "source", "sha256", "fetched", "frozen_from", "commit", "settings", "note"]
PACKAGE_DIR = Path(config.__file__).parent
INTERNAL_SOURCE = "internal"  # the source of a table edited in this repo
# What must be frozen before the run whose summaries go to the OMOP mapping (README, "Running a release", step 1); the
# injection freezes after it.
BEFORE_SUMMARIES = ("thl", "unit_mapping", "sote", "municipality_history", "org_codes", "posneg")


def is_frozen(entry: dict, today: str | None = None) -> bool:
    """Whether a lock row is frozen today (or on `today`): its frozen_from is the first frozen day."""
    return bool(entry["frozen_from"]) and (today or date.today().isoformat()) >= entry["frozen_from"]


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def gzip_bytes(data: bytes) -> bytes:
    """Gzip with no timestamp, so the same content always gives the same sha256."""
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0) as f:
        f.write(data)
    return buf.getvalue()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_lock(path: Path | None = None) -> dict[str, dict[str, str]]:
    """name -> its lock row (empty strings for empty fields)."""
    with open(path or config.REFS_LOCK_FILE, encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f, delimiter="\t"))
    return {r["name"]: {k: (r.get(k) or "") for k in FIELDS} for r in rows}


def write_lock(entries: dict[str, dict[str, str]], path: Path | None = None) -> None:
    path = Path(path or config.REFS_LOCK_FILE)
    tmp = path.with_suffix(".tmp")
    with open(tmp, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, delimiter="\t", lineterminator="\n")
        w.writeheader()
        for name in entries:
            w.writerow({k: entries[name].get(k, "") for k in FIELDS})
    tmp.replace(path)


def parse_settings(text: str) -> dict[str, str]:
    """A lock row's settings ('min_count=1000;prevalence_threshold=98') -> {key: value}; values stay text."""
    return dict(kv.split("=", 1) for kv in text.split(";") if "=" in kv)


def format_settings(settings: dict) -> str:
    return ";".join(f"{k}={v}" for k, v in settings.items())


def file_of(entry: dict[str, str]) -> Path:
    return PACKAGE_DIR / entry["path"]


def problems(names=None, lock: dict | None = None) -> list[str]:
    """What doesn't match the lock (missing file, other sha256), for the given names (default: all)."""
    lock = lock if lock is not None else read_lock()
    out = []
    for name in names or lock:
        if name not in lock:
            out.append(f"{name}: not in the refs lock {config.REFS_LOCK_FILE.name}")
            continue
        e = lock[name]
        internal = e["source"] == INTERNAL_SOURCE
        if internal and not is_frozen(e):
            continue  # edited here: pinned only from its freeze date on
        if internal and not e["sha256"]:
            out.append(f"{name}: frozen since {e['frozen_from']}, but its content isn't recorded yet: "
                       f"`python -m kanta.refs freeze {name} {e['frozen_from']}` records the file as it is now")
            continue
        path = file_of(e)
        if not path.is_file():
            out.append(f"{name}: {path} is missing")
        elif internal and sha256(path) != e["sha256"]:
            out.append(f"{name}: {path.name} changed during its freeze (since {e['frozen_from']}): restore it with git, "
                       f"or record the change as a fix for this release with "
                       f"`python -m kanta.refs fetch {name} --hotfix REASON`")
        elif sha256(path) != e["sha256"]:
            how = (f"frozen since {e['frozen_from']}: restore it with git, or for a fix this release can't do without "
                   f"`python -m kanta.refs fetch {name} --hotfix REASON`" if is_frozen(e) else
                   f"change it only with `python -m kanta.refs fetch {name}` (it updates the lock), or restore it "
                   f"with git")
            out.append(f"{name}: {path.name} differs from the refs lock (sha256 {sha256(path)[:12]}…, "
                       f"lock {e['sha256'][:12]}…): {how}")
    return out


def verify(names=None) -> None:
    """Raise when a reference file doesn't match the lock. Update files only with python -m kanta.refs fetch."""
    bad = problems(names)
    if bad:
        raise RuntimeError("Reference files don't match the refs lock:\n  " + "\n  ".join(bad) +
                           "\nUpdate them with `python -m kanta.refs fetch <name>` (which updates the lock), "
                           "or restore them with git.")

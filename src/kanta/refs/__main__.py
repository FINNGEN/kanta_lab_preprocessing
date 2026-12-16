"""External reference data: the one place that downloads it. The engine and the learners only read the committed files,
checked against the refs lock (src/kanta/refs/refs.lock.tsv).

  python -m kanta.refs status                 each file: matches the lock?, source, fetch date, freeze date
  python -m kanta.refs verify                 exit 1 when a file doesn't match the lock (CI, before a run)
  python -m kanta.refs check [NAME ...]       download, compare with the committed copy, print what changed. Never
                                              writes; exits 0 (--strict: 1 when something changed, for a scheduled job)
  python -m kanta.refs fetch NAME [--branch B] [--url U] [--freeze-after DATE | --next-release DATE]
                                              download, show the changes, write the file and update the lock. After
                                              the file's freeze date it refuses, unless --next-release DATE makes the
                                              update explicitly for the next release (and sets that freeze date).

For the files on GitHub (injection, harmonisation) check and fetch also resolve the branch to its commit, and for the
injection results read the settings they were made with (the injection repo's data/injection_metadata.json at that
commit, which must name the downloaded file by its sha256); fetch records both in the lock (commit, settings).

Names: injection, harmonisation, thl, sote, municipality_history, municipality_to_region (by hand only), and org_codes:
the engine's organisation-code table, built from sote and the municipality tables (kanta.refs.orgs), never downloaded.
Fetching one of its inputs rebuilds it; `fetch org_codes` rebuilds it alone (after a change to kanta.refs.orgs), and
verify also checks it matches a rebuild. The THL files
(thl, sote) are on koodistopalvelu.kanta.fi, reachable only from Finland and allowed countries: run check / fetch
from a machine that can reach it. An update is a data commit: the file and the lock together, after the golden tests
and a synthetic engine run.
"""

import argparse
import sys
from datetime import date
from pathlib import Path

from kanta import config
from kanta.refs import lock as L
from kanta.refs.sources import PATHS, SOURCES


def _source_url(name, entry, opts):
    src = SOURCES[name]
    if opts.get("url"):
        return opts["url"]
    if opts.get("branch") and name in ("injection", "harmonisation"):
        template = config.INJECTION_REPO_URL_TEMPLATE if name == "injection" else config.HARMONISATION_TABLE_URL_TEMPLATE
        return template.format(branch=opts["branch"])
    return entry.get("source") or src.default_source


def cmd_status(args, lock):
    bad = {p.split(":")[0] for p in L.problems(lock=lock)}
    today = date.today().isoformat()
    for name, e in lock.items():
        frozen = e["freeze_after"] and today > e["freeze_after"]
        state = "MISMATCH" if name in bad else "ok"
        print(f"{name:24} {state:8} fetched {e['fetched'] or '?':10}  freeze_after {e['freeze_after'] or '-':10}"
              f"{'  (frozen)' if frozen else ''}\n{'':24} {e['path']}  sha256 {e['sha256'][:12]}…\n{'':24} {e['source']}"
              + (f"\n{'':24} commit {e['commit']}" if e["commit"] else "")
              + (f"\n{'':24} settings {e['settings']}" if e["settings"] else ""))
    return 1 if bad else 0


def stale_built(lock) -> list[str]:
    """Built tables (org_codes) that differ from a rebuild of their committed inputs."""
    out = []
    for name, src in SOURCES.items():
        if src.built_from and name in lock and not L.problems([name], lock=lock) \
                and not L.problems(list(src.built_from), lock=lock) and src.get(lock[name], {}) != L.file_of(lock[name]).read_bytes():
            out.append(f"{name}: differs from a rebuild of {', '.join(src.built_from)} "
                       f"(rebuild it with `python -m kanta.refs fetch {name}`)")
    return out


def cmd_verify(args, lock):
    bad = L.problems(lock=lock) + stale_built(lock)
    for p in bad:
        print(p)
    print("refs lock: " + ("MISMATCH" if bad else f"all {len(lock)} files match"))
    return 1 if bad else 0


def _download(name, entry, opts):
    src = SOURCES[name]
    if src.get is None:
        raise SystemExit(f"{name}: no fetcher ({src.default_source}); update {entry['path']} by hand and "
                         f"run `python -m kanta.refs fetch {name} --from-file FILE` to record it")
    e = dict(entry, source=_source_url(name, entry, opts))
    return src.get(e, opts), e["source"]


def _extra(name, entry, url, data):
    """The extra lock fields of a download (commit, settings) and lines describing them; ({}, []) when the source has
    none."""
    extra = SOURCES[name].extra
    if extra is None:
        return {}, []
    return extra(dict(entry, source=url), data)


def _show(name, old: bytes, new: bytes, show_rows: int):
    lines, changes = SOURCES[name].diff(old, new)
    for line in lines:
        print(f"  {line}")
    if len(changes) and show_rows:
        print(changes.head(show_rows).to_string(index=False))
    return lines, changes


def cmd_check(args, lock):
    changed = errors = 0
    for name in args.names or [n for n in lock if SOURCES[n].get is not None]:
        e = _entry(name, lock)
        print(f"== {name}: {SOURCES[name].describe}")
        try:
            new, url = _download(name, e, vars(args))
        except SystemExit as x:
            print(f"  skipped: {x}")
            continue
        except Exception as x:  # offline, blocked, TLS: only a warning
            print(f"  WARNING: could not download {_source_url(name, e, vars(args))} ({x}); nothing compared")
            continue
        old = L.file_of(e).read_bytes() if L.file_of(e).exists() else b""
        try:
            fields, lines = _extra(name, e, url, new)
        except Exception as x:
            fields, lines = {}, [f"WARNING: commit / settings not read ({type(x).__name__}: {x})"]
        for line in lines:
            print(f"  {line}")
        moved = [k for k, v in fields.items() if v != e.get(k, "")]
        if moved:
            print(f"  lock differs in {', '.join(moved)} (lock: " + "; ".join(f"{k} {e.get(k) or '-'}" for k in moved) + ")")
        if L.sha256_bytes(new) == e["sha256"] and old == new:
            print("  same file as the committed one" + (" (fetch records the new " + ", ".join(moved) + ")" if moved else ""))
            continue
        try:
            _, changes = _show(name, old, new, args.show)
        except Exception as x:  # e.g. a download that isn't the file: report it, go on with the others
            print(f"  ERROR: could not compare with {url} ({type(x).__name__}: {x})")
            errors += 1
            continue
        changed += bool(len(changes))
    print(f"{changed} file(s) with changes" + (" (python -m kanta.refs fetch NAME to take them)" if changed else "")
          + (f"; {errors} could not be compared" if errors else ""))
    return 1 if errors or (args.strict and changed) else 0


def _entry(name, lock):
    """The lock row of `name`; a new one (path from PATHS, nothing else yet) for a file not in the lock."""
    if name in lock:
        return lock[name]
    rel = PATHS[name].resolve().relative_to(L.PACKAGE_DIR.resolve()).as_posix()
    return dict.fromkeys(L.FIELDS, "") | {"name": name, "path": rel}


def _write(name, e, new, url, fields, lock, args):
    """Show the changes, write the file and its lock row (in memory: the caller writes the lock)."""
    path = L.file_of(e)
    print(f"== {name}: {url}")
    _show(name, path.read_bytes() if path.exists() else b"", new, args.show)
    path.write_bytes(new)
    e.update(source=url, sha256=L.sha256(path), fetched=date.today().isoformat(), **fields)
    lock[name] = e
    return path


def _rebuild_built_from(names, lock, args):
    """Rebuild every table built from one of `names` (org_codes from sote and the municipality tables)."""
    out = []
    for name, src in SOURCES.items():
        if src.built_from and set(names) & set(src.built_from):
            L.write_lock(lock)  # the builder checks its inputs against the lock on disk
            e = _entry(name, lock)
            out.append(_write(name, e, src.get(e, {}), _built_source(name, lock), {}, lock, args))
    return out


def _built_source(name, lock):
    return __import__("kanta.refs.orgs", fromlist=["x"]).source_text(lock) if name == "org_codes" else name


def cmd_fetch(args, lock):
    name = args.name
    e = _entry(name, lock)
    today = date.today().isoformat()
    built = bool(SOURCES[name].built_from)
    if e["freeze_after"] and today > e["freeze_after"] and not args.next_release:
        raise SystemExit(f"{name} is frozen since {e['freeze_after']} (the release's freeze date): it won't change for "
                         f"this release. For the next release, pass --next-release YYYY-MM-DD (its freeze date).")
    if built and args.from_file:
        raise SystemExit(f"{name} is built from {', '.join(SOURCES[name].built_from)}, not taken from a file")
    if built:
        new, url, fields = SOURCES[name].get(e, {}), _built_source(name, lock), {}
    elif args.from_file:
        new, url = Path(args.from_file).read_bytes(), args.url or e["source"]
        fields = {"commit": "", "settings": ""} if SOURCES[name].extra else {}
    else:
        new, url = _download(name, e, vars(args))
        fields, lines = _extra(name, e, url, new)
        for line in lines:
            print(f"  {line}")
    path = L.file_of(e)
    if path.suffix == ".gz" and new[:2] != b"\x1f\x8b":  # a file downloaded by hand: stored gzipped, as committed
        from kanta.refs.sources import gzip_bytes
        new = gzip_bytes(new)
    if args.next_release:
        e["freeze_after"] = args.next_release
    elif args.freeze_after:
        e["freeze_after"] = args.freeze_after
    written = [_write(name, e, new, url, fields, lock, args)]
    written += _rebuild_built_from([name], lock, args)
    L.write_lock(lock)
    print(f"Wrote {', '.join(str(p) for p in written)} and updated {config.REFS_LOCK_FILE.name}. "
          f"Next: {SOURCES[name].then or 'commit them together'}.")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], formatter_class=argparse.RawDescriptionHelpFormatter,
                                 epilog="\n".join(__doc__.splitlines()[2:]))
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status", help="each file vs the lock")
    sub.add_parser("verify", help="exit 1 when a file doesn't match the lock")
    c = sub.add_parser("check", help="download and compare; never writes")
    c.add_argument("names", nargs="*", help=f"any of {', '.join(SOURCES)} (default: every file with a fetcher)")
    c.add_argument("--strict", action="store_true", help="exit 1 when something changed")
    f = sub.add_parser("fetch", help="download, show the changes, write the file and the lock")
    f.add_argument("name", choices=list(SOURCES))
    f.add_argument("--freeze-after", help="the release's freeze date (YYYY-MM-DD) to record")
    f.add_argument("--next-release", help="update a frozen file for the next release, with its freeze date")
    f.add_argument("--from-file", help="take the new content from this file instead of downloading (manual updates)")
    for p in (c, f):
        p.add_argument("--branch", help="injection / harmonisation: the branch to take (default: the lock's)")
        p.add_argument("--url", help="download from this URL instead of the lock's source")
        p.add_argument("--show", type=int, default=40, help="changed rows to print (default 40)")
    args = ap.parse_args(argv)
    unknown = set(getattr(args, "names", None) or []) - set(SOURCES)
    if unknown:
        ap.error(f"unknown reference file(s) {sorted(unknown)}: pick from {', '.join(SOURCES)}")
    lock = L.read_lock()
    return {"status": cmd_status, "verify": cmd_verify, "check": cmd_check, "fetch": cmd_fetch}[args.cmd](args, lock)


if __name__ == "__main__":
    sys.exit(main())

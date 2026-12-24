"""External reference data: the one place that downloads it. The engine and the learners only read the committed files,
checked against the refs lock (src/kanta/refs/refs.lock.tsv).

  python -m kanta.refs verify [--brief]       each file: matches the lock?, source, fetch date, freeze date; the
                                              freezes of the chain, the coding tables and posneg; warnings for the steps of the
                                              chain that may be stale (fetched before the step before them). Exit 1
                                              when a file doesn't match the lock, a built table isn't a rebuild of its
                                              inputs, or the freeze dates are out of order (CI, the image build, a run).
                                              --brief: the same checks without the file listing (the session hook)
  python -m kanta.refs check [NAME ...] [--include-frozen]
                                              download, compare with the committed copy, print what changed. Never
                                              writes. Default: every file not frozen today (a frozen one can't be
                                              taken until the next release); naming a file checks it anyway. Ends
                                              with a table (each file: frozen, upstream same / CHANGED / not
                                              compared) and what to do: ACT / INFO. Only upstream: verify checks the
                                              files against the lock
  python -m kanta.refs fetch NAME [--branch B] [--url U] [--hotfix REASON]
                                              download, show the changes, write the file and update the lock. After
                                              the file's freeze date it refuses, unless --hotfix REASON: a fix for this
                                              release, recorded in the lock's note (the freeze date stays)
  python -m kanta.refs freeze NAME DATE [--next-release]
                                              set the freeze date (YYYY-MM-DD, the first day fetch refuses to change
                                              the files: today freezes at once) of a file of the chain, of coding or of
                                              posneg (refused while gone texts wait for an answer: /update-posneg)

Freezes: the chain (thl, unit_mapping) -> injection -> harmonisation freezes step by step, in that order; the coding
tables (sote, municipality_history, org_codes) on one date (`freeze coding DATE`); the pos/neg table
(posneg) alone. The rules (what moves with what,
--next-release, hotfixes): README.md, "Reference files and freezes". unit_mapping and posneg are edited here, not fetched: their lock
row is checked only from its freeze date on; freeze records its sha256 when the date is today or earlier (for a later
date, on that day verify asks for the same freeze command, which records it then).

The lock is the list of sources: every file has a row, and the branch of a GitHub file is the one in its row's URL
(`fetch NAME --branch B` or `--url U` moves it, once).

For the files on GitHub (injection, harmonisation) check and fetch also resolve the branch to its commit, and for the
injection results read the settings they were made with (the injection repo's data/injection_metadata.json at that
commit, which must name the downloaded file by its sha256); fetch records both in the lock (commit, settings).

Names: injection, harmonisation, thl, unit_mapping, posneg, sote, municipality_history, and org_codes: the engine's organisation-code
table, built from sote and municipality_history (kanta.refs.orgs), never downloaded.
Fetching one of its inputs rebuilds it; `fetch org_codes` rebuilds it alone (after a change to kanta.refs.orgs), and
verify also checks it matches a rebuild. The THL files
(thl, sote) are on koodistopalvelu.kanta.fi, reachable only from Finland and allowed countries: run check / fetch
from a machine that can reach it. An update is a data commit: the file and the lock together, after pytest
and a synthetic engine run.
"""

import argparse
import re
import sys
from datetime import date
from pathlib import Path

from kanta import config
from kanta.refs import lock as L
from kanta.refs import orgs
from kanta.refs.lock import is_frozen
from kanta.refs.sources import ALONE, CHAIN, CHAIN_NAMES, CODING, SOURCES, STEP, freeze_unit


def _date(text):
    try:
        return date.fromisoformat(text).isoformat()
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a date (YYYY-MM-DD): {text}") from None


CHAIN_TEXT = " -> ".join("(" + ", ".join(step) + ")" if len(step) > 1 else step[0] for step in CHAIN)


def freeze_problems(lock) -> list[str]:
    """Freeze dates `freeze` wouldn't write: a file of the chain frozen later than (or without) a file of a later
    step, the files of a step or the coding tables on different dates."""
    out = []
    when = lambda n: lock[n]["frozen_from"] if n in lock else ""  # noqa: E731
    names = [n for n in CHAIN_NAMES if n in lock]
    for a in names:
        for b in names:
            da, db = when(a), when(b)
            if STEP[a] < STEP[b] and db and (not da or da > db):
                out.append(f"{a} (freeze {da or 'none'}) freezes after {b} ({db}): the chain {CHAIN_TEXT} freezes in "
                           f"order (python -m kanta.refs freeze {a} DATE)")
    for group, what in [*((step, f"the files of step {', '.join(step)}") for step in CHAIN if len(step) > 1),
                        (CODING, "the coding tables")]:
        dates = sorted({when(n) or "none" for n in group if n in lock})
        if len(dates) > 1:
            out.append(f"{what} have different freeze dates ({', '.join(dates)}): one date for all "
                       f"(python -m kanta.refs freeze {freeze_unit(group[0])} DATE)")
    return out


def stale_steps(lock) -> list[str]:
    """Fetched files of the chain fetched before the one before them: they may be built on its old version (the
    tables edited here have no fetch date to compare)."""
    names = [n for n in CHAIN_NAMES if n in lock and not SOURCES[n].internal]
    return [f"{b} may be stale: {a} was fetched on {lock[a]['fetched']}, after {b} ({lock[b]['fetched'] or '?'})"
            for a, b in zip(names, names[1:]) if lock[a]["fetched"] > lock[b]["fetched"]]


def _freeze_text(entry, today):
    d = entry["frozen_from"]
    return f"{d}{' (frozen)' if is_frozen(entry, today) else ''}" if d else "not frozen"


def _source_url(name, entry, opts):
    if opts.get("url"):
        return opts["url"]
    if opts.get("branch") and name in ("injection", "harmonisation"):
        template = config.INJECTION_REPO_URL_TEMPLATE if name == "injection" else config.HARMONISATION_TABLE_URL_TEMPLATE
        return template.format(branch=opts["branch"])
    return entry["source"]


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
    """Every file against the lock (listed), the freezes, the steps that may be stale (warnings), and the problems:
    a file that doesn't match, a built table that isn't a rebuild of its inputs, freeze dates out of order (exit 1).
    args.brief: the same checks and lines without the file listing."""
    mismatch = L.problems(lock=lock) + [f"{n}: not in the refs lock {config.REFS_LOCK_FILE.name} (every reference "
                                        f"file has a row)" for n in SOURCES if n not in lock]
    bad = {p.split(":")[0] for p in mismatch}
    today = date.today().isoformat()
    for name, e in ({} if args.brief else lock).items():
        origin = "edited here" if e["source"] == L.INTERNAL_SOURCE else f"fetched {e['fetched'] or '?'}"
        print(f"{name:24} {'MISMATCH' if name in bad else 'ok':8} {origin:18}  frozen_from {e['frozen_from'] or '-':10}"
              f"{'  (frozen)' if is_frozen(e, today) else ''}\n{'':24} {e['path']}  sha256 {e['sha256'][:12] or '-'}…"
              f"\n{'':24} {e['source']}"
              + (f"\n{'':24} commit {e['commit']}" if e["commit"] else "")
              + (f"\n{'':24} settings {e['settings']}" if e["settings"] else "")
              + (f"\n{'':24} note {e['note']}" if e["note"] else ""))
    print(("" if args.brief else "\n") + "freezes (fetch refuses from the date on):")
    steps = [[n for n in step if n in lock] for step in CHAIN]
    print("  chain   " + " -> ".join(f"{', '.join(step)} {_freeze_text(lock[step[0]], today)}"
                                    for step in steps if step))
    coding = [n for n in CODING if n in lock]
    if coding:
        print(f"  coding  {_freeze_text(lock[coding[0]], today)} ({', '.join(coding)})")
    for n in ALONE:
        if n in lock:
            print(f"  {n:7} {_freeze_text(lock[n], today)}")
    for line in stale_steps(lock):
        print(f"ACT   {line}")
    problems = mismatch + stale_built(lock) + freeze_problems(lock)
    if not args.brief:
        print()
    for line in problems:
        print(f"STOP  {line}")
    print("refs lock: " + ("MISMATCH" if problems else f"all {len(lock)} files match"))
    return 1 if problems else 0


def _refuse_unfinished(name, e, end):
    """Stop when a table edited here can't be pinned as it is (its Source.not_ready)."""
    why = SOURCES[name].not_ready(L.file_of(e).read_bytes()) if SOURCES[name].not_ready else []
    if why:
        raise SystemExit(f"{L.file_of(e).name}: " + "\n".join([*why, end]))


def cmd_freeze(args, lock):
    """Set the freeze date of a step of the chain (and of the steps before it with no date or a later one), of the
    coding tables, or of the pos/neg table (refused while gone texts wait for an answer). For a table edited here
    its sha256 is recorded when the date is today or earlier (the file as it is
    now), and left empty for a later date (edits stay free until then; on that day the same command records it)."""
    when = args.date
    if args.step == "coding":
        names = [n for n in CODING if n in lock]
    elif args.step in ALONE:
        names = [args.step]
        lock[args.step] = _entry(args.step, lock)
    else:
        i = STEP[args.step]
        later = lambda: [n for n in CHAIN_NAMES if STEP[n] > i and n in lock]  # noqa: E731
        same = [n for n in CHAIN[i] if n in lock]
        if args.next_release:
            names = same + later()
        else:
            ahead = [n for n in later() if lock[n]["frozen_from"] and lock[n]["frozen_from"] < when]
            if ahead:
                dated = ", ".join(f"{n} ({lock[n]['frozen_from']})" for n in ahead)
                raise SystemExit(f"{args.step} can't freeze after {dated}: the chain {CHAIN_TEXT} freezes in order. "
                                 f"Move the later steps first, or pass --next-release to move {args.step} and every "
                                 f"step after it to {when}.")
            names = same
        names += [n for n in CHAIN_NAMES if STEP[n] < i and n in lock
                  and (not lock[n]["frozen_from"] or lock[n]["frozen_from"] > when)]
    for n in names:  # a table edited here that isn't finished: refused before anything is written
        if is_frozen({"frozen_from": when}):
            _refuse_unfinished(n, lock[n], "Nothing frozen.")
    moved = [n for n in names if lock[n]["frozen_from"] != when]
    for n in moved:
        print(f"{n}: frozen_from {lock[n]['frozen_from'] or 'none'} -> {when}")
        lock[n]["frozen_from"] = when
    recorded = []
    for n in names:  # a table edited here: pinned from its freeze date on, as it is on that day
        if not SOURCES[n].internal:
            continue
        if not is_frozen(lock[n]):
            lock[n]["sha256"] = ""
            print(f"{n}: frozen from {lock[n]['frozen_from']}: free to edit until then; on that day "
                  f"`python -m kanta.refs freeze {n} {lock[n]['frozen_from']}` records it")
        elif n in moved or not lock[n]["sha256"]:
            lock[n]["sha256"] = L.sha256(L.file_of(lock[n]))
            recorded.append(n)
            print(f"{n}: recorded as it is now (sha256 {lock[n]['sha256'][:12]}…)")
    if not moved and not recorded:
        print(f"{args.step}: already frozen from {when}; nothing to change")
        return 0
    L.write_lock(lock)
    print(f"Updated {config.REFS_LOCK_FILE.name}. Next: commit it on its own (data: refs freeze {args.step} {when}).")
    if args.next_release:
        print("Then see what changed upstream since the last release: python -m kanta.refs check")
    return 0


def _download(name, entry, opts):
    e = dict(entry, source=_source_url(name, entry, opts))
    return SOURCES[name].get(e, opts), e["source"]


def _extra(name, entry, url, data):
    """The extra lock fields of a download (commit, settings) and lines describing them; ({}, []) when the source has
    none."""
    extra = SOURCES[name].extra
    if extra is None:
        return {}, []
    return extra(dict(entry, source=url), data)


def _show(name, old: bytes, new: bytes, show_rows: int, out=print):
    lines, changes = SOURCES[name].diff(old, new)
    for line in lines:
        out(f"  {line}")
    if len(changes) and show_rows:
        out(changes.head(show_rows).to_string(index=False))
    return lines, changes


def _compare(name, e, opts, show):
    """(same / changed / not compared, detail lines) for one file against its upstream source."""
    out = []
    try:
        new, url = _download(name, e, opts)
    except SystemExit as x:
        return "not compared", [f"  {x}"], ""
    except Exception as x:  # offline, blocked, TLS, a moved site
        return "not compared", [f"  could not download {_source_url(name, e, opts)} ({type(x).__name__}: {x})"], ""
    old = L.file_of(e).read_bytes() if L.file_of(e).exists() else b""
    try:
        fields, lines = _extra(name, e, url, new)
    except Exception as x:
        fields, lines = {}, [f"WARNING: commit / settings not read ({type(x).__name__}: {x})"]
    out += [f"  {line}" for line in lines]
    moved = [k for k, v in fields.items() if v != e.get(k, "")]
    if moved:
        out.append(f"  lock differs in {', '.join(moved)} (lock: "
                   + "; ".join(f"{k} {e.get(k) or '-'}" for k in moved) + "): fetch records the new one")
    if L.sha256_bytes(new) == e["sha256"] and old == new:
        return "same", out, ""
    try:
        lines, changes = _show(name, old, new, show, out.append)
    except Exception as x:  # e.g. a download that isn't the file
        return "not compared", out + [f"  could not compare with {url} ({type(x).__name__}: {x})"], ""
    summary = next((ln for ln in lines if " rows (was " in ln or "changes:" in ln), lines[0] if lines else "")
    return ("changed" if len(changes) else "same"), out, re.sub(r"[{}']", "", summary)


def _verdict(name, e, status, today):
    """The one-line result of a file, with its level: ACT (a decision to make) or INFO (nothing to do now)."""
    d = e.get("frozen_from", "")
    if status in ("same", "frozen"):
        return ""
    if status == "not compared":
        return f"ACT   {name}: not compared (above): check again later, or from a machine that can reach the source"
    if is_frozen(e, today):
        return f"INFO  {name}: CHANGED since the lock; frozen since {d}: for the next release"
    if d:
        return (f"ACT   {name}: CHANGED since the lock; freezes on {d}: take it before then "
                f"(python -m kanta.refs fetch {name}; how: src/kanta/refs/AGENTS.md), or it waits for the next release")
    return (f"ACT   {name}: CHANGED since the lock: take it with python -m kanta.refs fetch {name} "
            "(how: src/kanta/refs/AGENTS.md)")


def _table(rows: list[list[str]]) -> list[str]:
    widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))]
    return ["  ".join(c.ljust(w) for c, w in zip(r, widths)).rstrip() for r in rows]


def upstream(lock, names=None, *, include_frozen=False, opts=None, show=0, out=print) -> dict:
    """Compare files with their upstream sources, never writing: name -> same / changed / not compared / frozen.
    Default: every file with an upstream, except those frozen today (fetch refuses them, so a change waits for the
    next release); include_frozen or naming a file compares it anyway. Prints each compared file's detail, then one
    table (each file: frozen, upstream), then what to do: ACT (a decision to make), INFO (waits for the next release).
    Each download fails on its own timeout, so a slow site is "not compared", never "same"."""
    opts, today = opts or {}, date.today().isoformat()
    explicit = bool(names)
    names = [n for n in (names or list(lock)) if not SOURCES[n].internal]  # edited in this repo: no upstream
    results, summaries = {}, {}
    for name in names:
        e = _entry(name, lock)
        if not explicit and not include_frozen and is_frozen(e, today):
            results[name] = "frozen"
            continue
        status, lines, summaries[name] = _compare(name, e, opts, show)
        out(f"== {name}: {SOURCES[name].describe}")
        for line in lines:
            out(line)
        results[name] = status

    rows = [["table", "frozen", "upstream"]]
    for name, status in results.items():
        e = _entry(name, lock)
        d = e["frozen_from"]
        frozen = d if is_frozen(e, today) else f"from {d}" if d else "no"
        up = ("not checked  (frozen; --include-frozen compares it)" if status == "frozen" else
              f"CHANGED  {summaries.get(name, '')}".rstrip() if status == "changed" else status)
        rows.append([name, frozen, up])
    out("")
    for line in _table(rows):
        out(line)
    notes = sorted((v for v in (_verdict(n, _entry(n, lock), s, today) for n, s in results.items()) if v),
                   key=lambda v: v.startswith("INFO"))
    if notes:
        out("")
        for line in notes:
            out(line)
    counts = {s: sum(v == s for v in results.values()) for s in ("changed", "not compared", "same", "frozen")}
    out("upstream: " + ", ".join(f"{n} {s}" for s, n in counts.items() if n))
    return results


def cmd_check(args, lock):
    upstream(lock, args.names, include_frozen=args.include_frozen, opts=vars(args), show=args.show)
    return 0


def _entry(name, lock):
    """The lock row of `name`; a new one (its file's path, nothing else yet) for a source not in the lock yet."""
    if name in lock:
        return lock[name]
    rel = SOURCES[name].file.resolve().relative_to(L.PACKAGE_DIR.resolve()).as_posix()
    return dict.fromkeys(L.FIELDS, "") | {"name": name, "path": rel,
                                          "source": L.INTERNAL_SOURCE if SOURCES[name].internal else ""}


def _write(name, e, new, url, fields, lock, args, note=""):
    """Show the changes, write the file and its lock row (in memory: the caller writes the lock); `note`: why a frozen
    file was fetched (--hotfix), else empty."""
    path = L.file_of(e)
    print(f"== {name}: {url}")
    _show(name, path.read_bytes() if path.exists() else b"", new, args.show)
    path.write_bytes(new)
    e.update(source=url, sha256=L.sha256(path), fetched=date.today().isoformat(), note=note, **fields)
    lock[name] = e
    return path


def _rebuild_built_from(names, lock, args, note=""):
    """Rebuild every table built from one of `names` (org_codes from sote and municipality_history)."""
    out = []
    for name, src in SOURCES.items():
        if src.built_from and set(names) & set(src.built_from):
            L.write_lock(lock)  # the builder checks its inputs against the lock on disk
            e = _entry(name, lock)
            out.append(_write(name, e, src.get(e, {}), _built_source(name, lock), {}, lock, args, note))
    return out


def _built_source(name, lock):
    return orgs.source_text(lock) if name == "org_codes" else name


def cmd_fetch(args, lock):
    name = args.name
    e = _entry(name, lock)
    today = date.today().isoformat()
    built = bool(SOURCES[name].built_from)
    frozen = is_frozen(e, today)
    if frozen and not args.hotfix:
        raise SystemExit(f"{name} is frozen since {e['frozen_from']}: it won't change for this release. A fix this "
                         f"release can't do without: --hotfix REASON (the freeze date stays). For the next release: "
                         f"python -m kanta.refs freeze {freeze_unit(name)} YYYY-MM-DD --next-release, then fetch.")
    if args.hotfix and not frozen:
        raise SystemExit(f"{name} isn't frozen: fetch it without --hotfix")
    if frozen:
        _refuse_unfinished(name, e, "Nothing recorded.")
    for b, src in SOURCES.items():  # a table rebuilt from this one refuses too, before anything is written
        if name in src.built_from and is_frozen(_entry(b, lock), today) and not args.hotfix:
            raise SystemExit(f"{b} (built from {name}) is frozen since {lock[b]['frozen_from']} but {name} isn't: "
                             f"the {freeze_unit(b)} tables freeze together (python -m kanta.refs verify; "
                             f"python -m kanta.refs freeze {freeze_unit(b)} DATE). Nothing written.")
    note = f"hotfix {today}: {args.hotfix}" if args.hotfix else ""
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
        new = L.gzip_bytes(new)
    written = [_write(name, e, new, url, fields, lock, args, note)]
    written += _rebuild_built_from([name], lock, args, note)
    L.write_lock(lock)
    for line in stale_steps(lock):
        print(f"ACT   {line}")
    print(f"Wrote {', '.join(str(p) for p in written)} and updated {config.REFS_LOCK_FILE.name}. "
          f"Next: {SOURCES[name].then or 'commit them together'}.")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], formatter_class=argparse.RawDescriptionHelpFormatter,
                                 epilog="\n".join(__doc__.splitlines()[2:]))
    sub = ap.add_subparsers(dest="cmd", required=True)
    v = sub.add_parser("verify", help="each file vs the lock, the freezes; exit 1 on a mismatch or freeze dates out of "
                       "order")
    v.add_argument("--brief", action="store_true", help="the same checks without the file listing")
    c = sub.add_parser("check", help="download and compare; never writes")
    c.add_argument("names", nargs="*", help=f"any of {', '.join(SOURCES)} (default: every file with a fetcher)")
    c.add_argument("--include-frozen", action="store_true", help="also compare the files frozen today")
    f = sub.add_parser("fetch", help="download, show the changes, write the file and the lock")
    f.add_argument("name", choices=list(SOURCES))
    f.add_argument("--hotfix", metavar="REASON", help="fetch a frozen file anyway, for this release (a fix); the "
                   "reason goes in the lock's note")
    f.add_argument("--from-file", help="take the new content from this file instead of downloading (manual updates)")
    for p in (c, f):
        p.add_argument("--branch", help="injection / harmonisation: the branch to take (default: the lock's)")
        p.add_argument("--url", help="download from this URL instead of the lock's source")
        p.add_argument("--show", type=int, default=40, help="changed rows to print (default 40)")
    z = sub.add_parser("freeze", help="set the freeze date of a step of the chain, of the coding tables or of "
                       "the pos/neg table")
    z.add_argument("step", metavar="NAME", choices=[*CHAIN_NAMES, "coding", *ALONE],
                   help=f"a file of the chain {CHAIN_TEXT} (its step freezes), coding, or posneg")
    z.add_argument("date", type=_date, help="YYYY-MM-DD: the first day fetch refuses (today: at once)")
    z.add_argument("--next-release", action="store_true",
                   help="a step of the chain: also move every step after it to DATE (a new release)")
    args = ap.parse_args(argv)
    unknown = set(getattr(args, "names", None) or []) - set(SOURCES)
    if unknown:
        ap.error(f"unknown reference file(s) {sorted(unknown)}: pick from {', '.join(SOURCES)}")
    lock = L.read_lock()
    return {"verify": cmd_verify, "check": cmd_check, "fetch": cmd_fetch,
            "freeze": cmd_freeze}[args.cmd](args, lock)


if __name__ == "__main__":
    sys.exit(main())

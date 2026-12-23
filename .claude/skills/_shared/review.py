#!/usr/bin/env python3
"""SQL over a table review, for the review skills (/update-posneg, /update-ref). Reads a query on stdin.

A review compares a curated engine table with a learner's tally, one entry at a time, and records the answers. What
is skill-specific (the table and its columns, the extra views and macros, what an answer may be, the card) is in the
skill's spec.py, given with --spec. Views every review has (short column names from the spec; all strings):
  m  the table in the working tree (or --table)
  h  the same table at git HEAD (for the report)
  t  the tally (--tally)
  d  the answers so far (<work>/decisions.tsv; the last line per key wins), passes left out
  p  the keys passed (answer "pass": skipped for now; no decision, no evidence, left out of what is to review)
plus the spec's views (usually dec, the evidence, and cand, what is left to review). The spec also holds the review's
fixed queries: what is to review (TODO), the next entry of a pass with its evidence (NEXT), the table written back
(WRITE) and the report against HEAD (REPORT).

  review.py --spec S --tally T --todo             what is to review (counts per kind), and the spec's other checks
  review.py --spec S --tally T --next [PASS]      the next entry of a pass (default: the spec's first) with its
                                                  evidence, saved as the batch (k = 1) for --card and --decide;
                                                  a pass of groups saves the whole group (k = 1..n); PASS:KEY keeps
                                                  to one key, where the pass takes one
  review.py --spec S --tally T --write            write the table back: the table's rows with counts refreshed from
                                                  the tally and the answers applied, plus the answered new keys;
                                                  refuses (writes nothing) when a row would be lost, a key doubled or a
                                                  new key isn't in the tally. Written whole, then moved into place
  review.py --spec S --tally T --report           the written table against HEAD (added, changed, counts refreshed);
                                                  exit 1 when a row at HEAD is gone
  review.py --spec S --tally T --prune KIND        the rows a prune (a kind of the spec's PRUNE) would drop, numbered,
                                                  saved as <work>/prune_KIND.tsv; the table isn't touched
  review.py ... --prune KIND --drop [K ...]        drop them: decisions found on no other row ("only here") only when
                                                  their number K is given. Refuses with answers or a changed table
                                                  waiting, moved concepts left, or a tally not from a full run on
                                                  today's harmonisation table
  review.py --spec S --tally T < query.sql        any other query: print the result (several statements, each ending
                                                  in ';' at a line end: each result printed; --save takes the last)
  review.py ... --save batch < query.sql          also save it as <work>/batch.tsv, numbered k = 1..n
  review.py --spec S --decide "1=<answer>"        record answers for the saved batch's rows ("1=a 2=b 3-5=c")
  review.py --spec S --decide carry                record the saved batch's own `carry` values (a group of entries)
  review.py ... --decide "1=<a>" --note 1 "text"  ... with a NOTES text
  review.py --spec S --decide "1=pass"             pass the entry: skip it for now (a later answer replaces the pass)
  review.py --spec S --clear-passes                forget the passes, so the passed entries come up again
  review.py --spec S --status [--quiet]            where the last review stands: answers and passes kept, whether the
                                                  table differs from HEAD (written, not committed), what to do next;
                                                  --quiet prints nothing when it is clean (the session hook)
  review.py --spec S --commit RUN < body.txt       commit the table alone as "data: <table> from RUN" (body on stdin;
                                                  not on master or a detached HEAD; never pushes), then move
                                                  decisions.tsv aside (decisions_<date>.tsv)
  review.py --spec S --tally T --run-info          the engine run the tally comes from: its log (<release>.log, in
                                                  the tally's folder or the one above), the run name, when the engine
                                                  ran, its code, and whether the reviewed table changed since
  review.py ... --card --propose <a> --why "..."  the saved entry (batch.tsv, k = 1) as a card: the key boxed, the
                                                  proposal under it, then the spec's evidence lines
"""
import argparse
import csv
import importlib.util
import io
import os
import re
import subprocess
import sys
import textwrap
from pathlib import Path

import duckdb
import pandas as pd

from kanta import config, log_utils, privacy
from kanta.refs import lock as refs_lock

BOX = 68  # inner width of the card's box
PASS = "pass"  # the answer that skips an entry, stored in the first answer column


def load_spec(path: str):
    spec = importlib.util.spec_from_file_location("review_spec", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def read(S, src) -> pd.DataFrame:
    short = {v: k for k, v in S.FULL.items()}
    return pd.read_csv(src, sep="\t", dtype=str, keep_default_na=False, quoting=csv.QUOTE_NONE,
                       escapechar=S.ESCAPECHAR).rename(columns=short)


def write(S, df: pd.DataFrame, path: Path, cols: list[str], full_names: bool):
    """Tab-joined, LF, no quoting: a field with a tab or newline (or a backslash, where the table is read with an
    escape character) can't be written, so nothing is."""
    bad_chars = r"[\t\r\n\\]" if S.ESCAPECHAR else r"[\t\r\n]"
    bad = df[cols].apply(lambda c: c.astype(str).str.contains(bad_chars)).any(axis=1)
    if bad.any():
        sys.exit(f"{int(bad.sum())} row(s) with a tab, newline or backslash in a field: not written")
    head = [S.FULL.get(c, c) for c in cols] if full_names else cols
    lines = ["\t".join(head)] + ["\t".join(map(str, r)) for r in df[cols].itertuples(index=False)]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def answer_col(S) -> str:
    """The first answer column (after the key): where a pass is stored."""
    return [c for c in S.DEC_COLS if c not in S.KEY][0]


def decisions(S, work: Path) -> pd.DataFrame:
    """The answers so far, the last line per key; passes included (answer column = PASS)."""
    dec = work / "decisions.tsv"
    if not dec.exists():
        return pd.DataFrame(columns=S.DEC_COLS)
    return read(S, dec).drop_duplicates(S.KEY, keep="last")


def connect(S, args) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    for macro in S.MACROS:
        con.execute(macro)
    m = read(S, args.table)
    rel = S.TABLE_FILE.resolve().relative_to(config.REPO_DIR)
    head = subprocess.run(["git", "-C", str(config.REPO_DIR), "show", f"HEAD:{rel}"], capture_output=True, text=True)
    h = read(S, io.StringIO(head.stdout)) if head.returncode == 0 else m.iloc[:0]
    if not Path(args.tally).is_file():
        sys.exit(f"no tally at {args.tally}")
    found = privacy.scan_file(args.tally)  # the tally's counts go into a committed table: people-gated or nothing
    if found:
        sys.exit("STOP: the tally has counts under the people threshold: nothing reviewed or written; the learner "
                 "needs a fix\n" + "\n".join(found))
    t = read(S, args.tally)
    doubled = t[t.duplicated(S.KEY, keep=False)]
    if len(doubled):  # caught here, not at --write after the whole review
        sys.exit(f"STOP: {len(doubled)} tally rows share a key: nothing reviewed or written; the learner needs a fix\n"
                 + doubled[S.KEY].drop_duplicates().head(10).to_string(index=False))
    a = decisions(S, Path(args.work))
    passed = a[answer_col(S)] == PASS
    d, p = a[~passed], a.loc[passed, S.KEY]
    for name, df in (("m", m), ("h", h), ("t", t), ("d", d), ("p", p)):
        con.register(f"_{name}", df.astype("string"))  # string even when empty (duckdb would guess a type)
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM _{name}")
    for view in S.VIEWS:
        con.execute(view)
    return con


def box(fields: list[tuple[str, str]], propose: str | None, why: str | None) -> list[str]:
    """The top of a card: the fields being decided in a box (label, value; long values wrapped), the proposal under it
    (none when propose is None: the card shows it its own way)."""
    width = max(len(label) for label, _ in fields)
    body = []
    for label, value in fields:
        wrapped = textwrap.wrap(value, BOX - width - 5, break_long_words=True, break_on_hyphens=False) or [""]
        body += [f"{label.ljust(width)}   {wrapped[0]}"] + [f"{'':<{width}}   {x}" for x in wrapped[1:]]
    out = ["╔══ DECIDING " + "═" * (BOX - 12) + "╗"]
    out += [f"║  {x.ljust(BOX - 2)}║" for x in body]
    out += ["╚" + "═" * BOX + "╝"]
    if propose is not None:
        out += [f"  PROPOSED   {propose}   {why or ''}".rstrip(), ""]
    return out


def lines(label_values: list[tuple[str, str]]) -> list[str]:
    """The card's lines under the box: '  label      value', the label left out on continuation lines."""
    return [f"  {label:<9}  {value}" for label, value in label_values]


def ids(spec: str) -> list[int]:
    a, _, b = spec.partition("-")
    return list(range(int(a), int(b or a) + 1))


def decide(S, args):
    work = Path(args.work)
    batch = read(S, work / "batch.tsv").set_index("k")
    notes = {k: v for k, v in (args.note or [])}
    rows = []
    if args.decide.strip().lower() == "carry":
        if "carry" not in batch:
            sys.exit("the saved batch has no values to carry over: answer it with 1=<value>")
        args.decide = " ".join(f"{k}={v}" for k, v in batch["carry"].items())
    for item in args.decide.split():
        spec, _, value = item.partition("=")
        try:
            answer = ({c: (PASS if c == answer_col(S) else "") for c in S.DEC_COLS if c not in S.KEY + ["NOTES"]}
                      if value.strip().lower() == PASS else S.answer(value))
        except ValueError as e:
            sys.exit(f"{item}: {e}")
        for k in ids(spec):
            r = batch.loc[str(k)]
            rows.append({**{c: r[c] for c in S.KEY}, **answer, "NOTES": notes.get(str(k), "")})
    dec = work / "decisions.tsv"
    old = read(S, dec) if dec.exists() else pd.DataFrame(columns=S.DEC_COLS)
    write(S, pd.concat([old, pd.DataFrame(rows, columns=S.DEC_COLS)], ignore_index=True), dec, S.DEC_COLS, False)
    for r in rows:
        key = "\t".join(repr(r[c]) if i else r[c] for i, c in enumerate(S.KEY))
        given = " ".join(f"{c}={r[c]}" for c in S.DEC_COLS if c not in S.KEY + ["NOTES"] and r[c] != "")
        print(f"  {key}\t-> {given or '(empty)'}" + (f"\t({r['NOTES']})" if r["NOTES"] else ""))
    print(f"{len(rows)} decision(s) recorded in {dec}")


def clear_passes(S, args):
    dec = Path(args.work) / "decisions.tsv"
    if not dec.exists():
        return print("no decisions yet")
    old = read(S, dec)
    keep = old[old[answer_col(S)] != PASS]
    write(S, keep, dec, S.DEC_COLS, False)
    print(f"{len(old) - len(keep)} pass line(s) removed from {dec}")


def git(*args: str, stdin: str | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(config.REPO_DIR), *args], input=stdin, capture_output=True, text=True)


def table_changed(S) -> bool | None:
    """The table in the working tree differs from HEAD (staged or not); None when git can't tell (no checkout here)."""
    if git("rev-parse", "--git-dir").returncode:  # outside a checkout `git diff` compares files and exits 1
        return None
    rel = S.TABLE_FILE.resolve().relative_to(config.REPO_DIR)
    code = git("diff", "--quiet", "HEAD", "--", str(rel)).returncode
    return None if code > 1 else code == 1


def show_status(S, args):
    """Where the last review stands: answers and passes kept, whether the table differs from HEAD, what to do.
    args.quiet: nothing when it is clean."""
    a = decisions(S, Path(args.work))
    passed = int((a[answer_col(S)] == PASS).sum())
    answered = len(a) - passed
    changed = table_changed(S)
    if getattr(args, "quiet", False) and not (answered + passed or changed):
        return
    rel = S.TABLE_FILE.resolve().relative_to(config.REPO_DIR)
    print(f"answers:  {answered} answered, {passed} passed  ({Path(args.work) / 'decisions.tsv'})")
    print(f"table:    {rel} " + {True: "differs from HEAD (not committed)", False: "same as HEAD",
                                     None: "not compared with HEAD (git can't tell here)"}[changed])
    if answered + passed and changed:
        print("next:     the last review was written but not committed: finish it (report, checks, --commit) "
              "before starting a new one")
    elif answered + passed:
        print("next:     a review stopped before writing: continue it or start over (move decisions.tsv aside)")
    elif changed:
        print("next:     the table was changed outside a review: say so; the review compares the tally with it as it is")
    else:
        print("next:     clean: start the review")


def commit(S, args):
    """Commit the reviewed table alone, as `data: <table> from <run>` with the body from stdin; never push. Then move
    decisions.tsv aside, so the next review starts clean."""
    branch = git("symbolic-ref", "--quiet", "--short", "HEAD").stdout.strip()
    if not branch:
        sys.exit("detached HEAD: check out the dev branch first; not committed")
    if branch in ("master", "main"):
        sys.exit(f"on {branch}: data commits go on the dev branch; not committed")
    if not table_changed(S):
        sys.exit("the table is the same as HEAD: nothing to commit")
    rel = S.TABLE_FILE.resolve().relative_to(config.REPO_DIR)
    body = sys.stdin.read().strip()
    message = f"data: {S.TABLE_FILE.name.split('.')[0]} from {args.commit}" + (f"\n\n{body}" if body else "")
    done = git("commit", "-q", "-F", "-", "--", str(rel), stdin=message)  # the table only, whatever else is staged
    if done.returncode != 0:
        sys.exit(f"git commit failed (the pre-commit privacy scan?):\n{done.stdout}{done.stderr}")
    print(git("log", "-1", "--format=%h %s").stdout.strip() + f"   (on {branch}, not pushed)")
    dec = Path(args.work) / "decisions.tsv"
    if dec.exists():
        stamp = pd.Timestamp.now().strftime("%Y-%m-%d")
        dest = dec.with_name(f"decisions_{stamp}.tsv")
        i = 2
        while dest.exists():
            dest, i = dec.with_name(f"decisions_{stamp}_{i}.tsv"), i + 1
        dec.rename(dest)
        print(f"answers moved aside: {dest}")


def find_log(tally: Path) -> Path | None:
    """The engine log of the tally's run: the one *.log in the tally's folder, else in the folder above (a release
    folder: <release>.log next to tallies/). None when there is none, or several."""
    for folder in (tally.parent, tally.parent.parent):
        logs = sorted(folder.glob("*.log"))
        if len(logs) == 1:
            return logs[0]
        if len(logs) > 1:
            sys.exit(f"several logs in {folder}: {', '.join(x.name for x in logs)}; keep only the run's")
    return None


def show_run_info(S, args):
    """The run name (the log's name), when the engine ran, its code, and the reviewed table: its sha256 in that run
    against the working tree and HEAD."""
    log = find_log(Path(args.tally))
    if log is None:
        print(f"run: unknown (no engine log next to {args.tally}: copy <release>.log with the tallies, or ask)")
        return
    meta = log_utils.parse_header(log.read_text(encoding="utf-8", errors="replace"))
    if not meta:
        print(f"run: {log.stem} (log {log}; no META header: an engine from before the header, so the table can't "
              "be checked)")
        return
    one = dict(meta)
    rel = S.TABLE_FILE.resolve().relative_to(Path(config.__file__).parent)
    run_sha = next((v.split(" sha256 ")[1] for k, v in meta if k == "table" and v.split(" sha256 ")[0] == str(rel)), None)
    tree_sha = refs_lock.sha256(S.TABLE_FILE)
    git_rel = S.TABLE_FILE.resolve().relative_to(config.REPO_DIR)
    head = subprocess.run(["git", "-C", str(config.REPO_DIR), "show", f"HEAD:{git_rel}"], capture_output=True)
    head_sha = refs_lock.sha256_bytes(head.stdout) if head.returncode == 0 else None
    print(f"run:      {log.stem}   (log {log})")
    print(f"engine:   started {one.get('start', '?')}, code {one.get('code', '?')}")
    if run_sha is None:
        print(f"table:    {rel} not in the run's header")
    else:
        def same(x):
            return "same" if x == run_sha else "CHANGED since the run" if x else "?"
        print(f"table:    {rel} in the run {run_sha[:12]}; working tree: {same(tree_sha)}; HEAD: {same(head_sha)}")


def keys(S, df: pd.DataFrame) -> set[tuple]:
    return set(df[S.KEY].itertuples(index=False, name=None))


def titled(con, queries: list[tuple[str, str]]):
    """Each (title, query): the title, then the result."""
    for title, sql in queries:
        print(f"== {title}")
        show(con.sql(sql).df())
        print()


def save_batch(S, df: pd.DataFrame, work: Path, name: str = "batch"):
    df = df.copy()
    df.insert(0, "k", [str(i) for i in range(1, len(df) + 1)])
    write(S, df, work / f"{name}.tsv", list(df.columns), False)
    return df


def next_entry(S, args, con):
    """The next entry of a pass (the spec's NEXT query), saved as the batch, shown with its evidence."""
    name, _, only = (args.next or next(iter(S.NEXT))).partition(":")
    if name not in S.NEXT:
        sys.exit(f"--next takes one of: {', '.join(S.NEXT)}")
    if bool(only) != ("getvariable('only_key')" in S.NEXT[name]):
        sys.exit(f"the {name} pass {'takes no key' if only else f'needs a key: --next {name}:<key>'}")
    con.execute("SET VARIABLE only_key = $1", [only])
    df = con.sql(S.NEXT[name]).df().fillna(S.NA).astype(str)
    if df.empty:
        (Path(args.work) / "batch.tsv").unlink(missing_ok=True)
        return print(f"nothing left in the {args.next or name} pass")
    row = save_batch(S, df, Path(args.work)).iloc[0]
    width = max(len(c) for c in row.index)
    print("\n".join(f"{c:<{width}}  {v}" for c, v in row.items()))
    if len(df) > 1:
        print(f"(the first of {len(df)} entries in this group, k = 1-{len(df)})")


def replace_table(S, args, df: pd.DataFrame):
    """Written whole next to the table, then moved over it (the repo syncs at once: never a half-written file)."""
    out = Path(args.table)
    part = out.with_name(f".{out.name}.writing")
    write(S, df, part, S.TABLE_COLS, True)
    os.replace(part, out)


def write_table(S, args, con):
    """The spec's WRITE query as the table: checked (no row of the table lost, no key twice, every new key from the
    tally)."""
    df = con.sql(S.WRITE).df().fillna(S.NA).astype(str)
    missing = [c for c in S.TABLE_COLS if c not in df.columns]
    if missing:
        sys.exit(f"the write query lacks the table's columns {missing}: not written")
    doubled = df[df.duplicated(S.KEY, keep=False)]
    if len(doubled):
        sys.exit(f"{len(doubled)} rows share a key: not written\n{doubled[S.KEY].head(10).to_string(index=False)}")
    old, new = keys(S, con.sql("SELECT * FROM m").df()), keys(S, df)
    tally = keys(S, con.sql("SELECT * FROM t").df())
    if old - new:
        sys.exit(f"{len(old - new)} row(s) of the table would be lost: not written")
    if (new - old) - tally:
        sys.exit(f"{len((new - old) - tally)} new key(s) not in the tally: not written")
    replace_table(S, args, df)
    print(f"wrote {args.table}: {len(old)} rows kept, {len(new - old)} added, {len(df)} in all")


def report(S, con):
    """The spec's REPORT queries (m, now the written table, against h, the table at HEAD); exit 1 if a row is gone."""
    if table_changed(S) is False:
        print("the table is the same as HEAD: nothing was written (run --write first)")
    titled(con, S.REPORT)
    lost = keys(S, con.sql("SELECT * FROM h").df()) - keys(S, con.sql("SELECT * FROM m").df())
    print(f"lost: {len(lost)} row(s) at HEAD not in the table")
    if lost:
        sys.exit("STOP: rows were lost; the table must keep every row it had")


def prune_blockers(S, args, con, df: pd.DataFrame) -> list[str]:
    """Why the rows can't be dropped now; empty when they can."""
    out = []
    if len(decisions(S, Path(args.work))):
        out.append("answers or passes are waiting: write and commit the review first")
    if table_changed(S):
        out.append("the table differs from HEAD: commit it first (a prune is a commit of its own)")
    moves = con.sql("SELECT count(DISTINCT OMOP) FROM moved").fetchone()[0]
    if moves:
        out.append(f"{moves} moved concept(s) not reviewed: their old rows are what shows the move (--next move)")
    seen = keys(S, df) & keys(S, con.sql("SELECT * FROM t").df())
    if seen:
        out.append(f"{len(seen)} of the rows are in the tally: its run and the harmonisation table don't match")
    log = find_log(Path(args.tally))
    meta = log_utils.parse_header(log.read_text(encoding="utf-8", errors="replace")) if log else []
    if "test=False" not in dict(meta).get("args", "").split():
        out.append("the tally's run isn't known to be a full one (no engine log next to it, or a --test run)")
    table = config.HARMONISATION_TABLE_FILE
    ran_with = [v.split(" sha256 ")[1] for k, v in meta if k == "table" and v.split(" sha256 ")[0].endswith(table.name)]
    if ran_with != [refs_lock.sha256(table)]:
        out.append("the tally's run used another harmonisation table than today's")
    return out


def prune(S, args, con):
    """List the rows of a prune, or drop them (args.drop: the numbers of the "only here" rows to drop as well)."""
    queries = getattr(S, "PRUNE", {})
    if args.prune not in queries:
        sys.exit(f"--prune takes one of: {', '.join(queries) or 'nothing (this table has no prune)'}")
    df = con.sql(queries[args.prune]).df().fillna(S.NA).astype(str)
    df = save_batch(S, df, Path(args.work), f"prune_{args.prune}")
    counts = df["kind"].value_counts()
    total = con.sql("SELECT count(*) FROM m").fetchone()[0]
    print(f"{args.prune} prune: {len(df)} of {total} rows: {counts.get('undecided', 0)} undecided, "
          f"{counts.get('copied', 0)} decided and also on a row that stays, {counts.get('only here', 0)} decided only here")
    blockers = prune_blockers(S, args, con, df)
    if args.drop is None:
        only = df[df["kind"] == "only here"]
        if len(only):
            print("\ndecided only here (kept unless their k is given to --drop):")
            show(only.drop(columns=["kind", "DECIDED"]))
        print(f"\nall of them: {Path(args.work) / f'prune_{args.prune}.tsv'}\nnothing dropped"
              + "".join(f"\nblocked: {b}" for b in blockers))
        return
    if blockers:
        sys.exit("not dropped:\n" + "\n".join(blockers))
    unknown = set(args.drop) - set(df.loc[df["kind"] == "only here", "k"])
    if unknown:
        sys.exit(f"not the number of a row decided only here: {', '.join(sorted(unknown))}; nothing dropped")
    drop = keys(S, df[(df["kind"] != "only here") | df["k"].isin(args.drop)])
    m = con.sql("SELECT * FROM m").df()
    keep = m[[k not in drop for k in m[S.KEY].itertuples(index=False, name=None)]]
    replace_table(S, args, keep)
    print(f"dropped {len(m) - len(keep)}, {len(keep)} rows left")


def show(df: pd.DataFrame):
    with pd.option_context("display.max_rows", 500, "display.max_colwidth", 90, "display.width", 250):
        print(df.to_string(index=False, justify="left", max_colwidth=120) if len(df) else "(no rows)")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0], epilog=__doc__.split("\n", 2)[2],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--spec", required=True, help="the skill's spec.py")
    ap.add_argument("--table", help="the table read as view m (default: the spec's table; h is always the one at HEAD)")
    ap.add_argument("--tally", help="the learner's tally (required, except with --decide)")
    ap.add_argument("--work", help="decisions folder (default: the spec's)")
    ap.add_argument("--save", metavar="NAME", help="save the result as <work>/NAME.tsv with a k column")
    ap.add_argument("--todo", action="store_true", help="what is to review, and the spec's other checks")
    ap.add_argument("--next", nargs="?", const="", metavar="PASS", help="the next entry of a pass, saved as the batch")
    ap.add_argument("--write", action="store_true", help="write the table back (answers applied, counts refreshed)")
    ap.add_argument("--report", action="store_true", help="the written table against HEAD; exit 1 if a row is lost")
    ap.add_argument("--prune", metavar="KIND", help="list the rows a prune would drop (posneg: soft, hard)")
    ap.add_argument("--drop", nargs="*", metavar="K", help="with --prune: drop them (K: 'only here' rows to drop too)")
    ap.add_argument("--decide", metavar="ANSWERS", help='answers for the saved batch: "1=<a> 2=<b> 3-5=<c>"')
    ap.add_argument("--run-info", action="store_true", help="the engine run the tally comes from (its log next to it)")
    ap.add_argument("--clear-passes", action="store_true", help="forget the passes: the passed entries come up again")
    ap.add_argument("--status", action="store_true", help="where the last review stands (answers, table vs HEAD)")
    ap.add_argument("--quiet", action="store_true", help="with --status: print nothing when the review is clean")
    ap.add_argument("--commit", metavar="RUN", help="commit the table alone as 'data: <table> from RUN' (body on stdin)")
    ap.add_argument("--note", nargs=2, action="append", metavar=("K", "TEXT"), help="NOTES for batch row K")
    ap.add_argument("--card", action="store_true", help="print the saved entry as a card (with --propose, --why)")
    ap.add_argument("--propose", default="?", help="the proposed answer, for --card")
    ap.add_argument("--why", help="the proposal's source and reason, for --card")
    args = ap.parse_args()
    S = load_spec(args.spec)
    args.table = args.table or str(S.TABLE_FILE)
    args.work = args.work or S.WORK
    if args.status:  # reads only: no work folder made
        return show_status(S, args)
    Path(args.work).mkdir(parents=True, exist_ok=True)
    if args.decide:
        return decide(S, args)
    if args.clear_passes:
        return clear_passes(S, args)
    if args.commit:
        return commit(S, args)
    if not args.tally:
        sys.exit(f"pass --tally <{S.TALLY_NAME}>")
    if args.run_info:
        return show_run_info(S, args)
    con = connect(S, args)
    if args.card:
        r = read(S, Path(args.work) / "batch.tsv").iloc[0].to_dict()
        print("\n".join(S.card(r, con, args, box, lines)))
        return
    if args.todo:
        return titled(con, S.TODO)
    if args.next is not None:
        return next_entry(S, args, con)
    if args.prune:
        return prune(S, args, con)
    if args.write:
        return write_table(S, args, con)
    if args.report:
        return report(S, con)

    statements = [st for st in re.split(r";[ \t]*(?:\n|$)", sys.stdin.read()) if st.strip()]
    *before, last = statements or ["SELECT 'no query' AS error"]
    for st in before:  # several statements: each result printed (CREATE etc. print nothing), --save takes the last
        rel = con.sql(st)
        if rel is not None:
            show(rel.df())
    df = con.sql(last).df().fillna(S.NA).astype(str)
    if args.save:
        df = save_batch(S, df, Path(args.work), args.save)
    show(df)


if __name__ == "__main__":
    main()

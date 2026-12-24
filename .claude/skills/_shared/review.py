#!/usr/bin/env python3
"""SQL over a table review, for the review skills (/update-posneg, /update-ref). Reads a query on stdin.

A review compares a curated engine table with a learner's tally, one entry at a time, and records the answers. What
is skill-specific (the table and its columns, the extra views and macros, what an answer may be, the card) is in the
skill's spec.py, given with --spec. Views every review has (short column names from the spec; all strings):
  m  the table in the working tree (or --table)
  h  the same table at git HEAD (for the report)
  t  the tally (--tally); fell: rows of the table that the tally still has, but under the spec's FLOOR (key, COUNT now)
  d  the answers so far (<work>/decisions.tsv; the last line per key wins), passes left out
  p  the keys passed (answer "pass": skipped for now; no decision, no evidence, left out of what is to review)
plus the spec's views (usually dec, the evidence, and cand, what is left to review). The spec also holds the review's
fixed queries: what is to review (TODO), the next entry of a pass with its evidence (NEXT), the table written back
(WRITE) and the report against HEAD (REPORT).

  review.py --spec S --tally T --todo             what is to review (counts per kind), and the spec's other checks
  review.py --spec S --tally T --next [PASS]      the next entry of a pass (default: the spec's first) with its
                                                  evidence, saved as the batch (k = 1) for --card and --decide;
                                                  a pass of groups saves the whole group (k = 1..n); PASS:KEY keeps
                                                  to one key, where the pass takes one. With --card: as a card, with
                                                  the spec's own proposal when it computes one
  review.py --spec S --tally T --write            write the table back: the table's rows with counts refreshed from
                                                  the tally and the answers applied, plus the answered new keys;
                                                  refuses (writes nothing) when a row would be lost (but those the
                                                  spec's MAY_DROP names, gone from the tally), a key doubled or a
                                                  new key isn't in the tally. Written whole, then moved into place
  review.py --spec S --tally T --report           the written table against HEAD (added, changed, counts refreshed);
                                                  exit 1 when a row at HEAD is gone
  review.py --spec S --tally T --preview          what --write would drop, keep, copy and publish unread, before it; the
                                                  full lists in <work>/<name>.tsv (specs with a PREVIEW)
  review.py --spec S --tally T --accept-tally     the user's word that this tally isn't from a partial run (specs with a
                                                  SIZE: much smaller than the table, every command stops until then);
                                                  holds for this file only
  review.py --spec S --drop-gone [now]            list (now: drop) the gone texts kept for an answer (specs with a
                                                  LEFTOVER)
  review.py --spec S --tally T < query.sql        any other query: print the result (several statements, each ending
                                                  in ';' at a line end: each result printed; --save takes the last)
  review.py ... --save batch < query.sql          also save it as <work>/batch.tsv, numbered k = 1..n
  review.py --spec S --decide "1=<answer>"        record answers for the saved batch's rows ("1=a 2=b 3-5=c")
  review.py --spec S --decide carry                record the saved batch's own `carry` values (a group of entries)
  review.py ... --decide "1=<a>" --note 1 "text"  ... with a NOTES text
  review.py ... --decide "1=<a>" --next --card    answer, then the next entry as a card, in one call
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
QUESTION = 2000  # characters AskUserQuestion shows; a longer question is refused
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
    # another table than the spec's (--table), or one that changed format since HEAD: nothing at HEAD to compare it with
    if Path(args.table).resolve() != S.TABLE_FILE.resolve() or list(h.columns) != list(m.columns):
        h = m
    if not Path(args.tally).is_file():
        sys.exit(f"no tally at {args.tally}")
    found = privacy.scan_file(args.tally)  # the tally's counts go into a committed table: people-gated or nothing; nor its texts' dates, names...
    if found:
        sys.exit("STOP: the tally has counts under the people threshold, or texts with a date, phone number or name: "
                 "nothing reviewed or written; make it again with the current learner, or fix the learner\n" + "\n".join(found))
    t = read(S, args.tally)
    doubled = t[t.duplicated(S.KEY, keep=False)]
    if len(doubled):  # caught here, not at --write after the whole review
        sys.exit(f"STOP: {len(doubled)} tally rows share a key: nothing reviewed or written; the learner needs a fix\n"
                 + doubled[S.KEY].drop_duplicates().head(10).to_string(index=False))
    if hasattr(S, "FLOOR"):  # rarer rows don't exist for the review; h keeps them, to say what a write drops
        low = t[pd.to_numeric(t["COUNT"], errors="coerce") < S.FLOOR]
        fell = low.merge(m[S.KEY], on=S.KEY)[[*S.KEY, "COUNT"]]  # not gone from the data: only too rare now
        t, m = (df[~(pd.to_numeric(df["COUNT"], errors="coerce") < S.FLOOR)] for df in (t, m))
    else:
        fell = t.iloc[:0][[*S.KEY]].assign(COUNT="")
    a = decisions(S, Path(args.work))
    passed = a[answer_col(S)] == PASS
    d, p = a[~passed], a.loc[passed, S.KEY]
    for name, df in (("m", m), ("h", h), ("t", t), ("fell", fell), ("d", d), ("p", p)):
        con.register(f"_{name}", df.astype("string"))  # string even when empty (duckdb would guess a type)
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM _{name}")
    if hasattr(S, "prepare"):
        S.prepare(con)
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
    if args.card:
        return print_card(S, args, con)
    width = max(len(c) for c in row.index)
    print("\n".join(f"{c:<{width}}  {v}" for c, v in row.items()))
    if len(df) > 1:
        print(f"(the first of {len(df)} entries in this group, k = 1-{len(df)})")


def print_card(S, args, con):
    """The saved batch as a card; the proposal is the given one, else the spec's own (columns propose, why)."""
    r = read(S, Path(args.work) / "batch.tsv").iloc[0].to_dict()
    if args.propose is None:
        args.propose, args.why = r.get("propose", "?"), args.why or r.get("why")
    text = "\n".join(S.card(r, con, args, box, lines))
    print(text)
    if len(text) > QUESTION - 100:  # room for the question itself
        print(f"\nNOTE: {len(text):,} characters, a question takes {QUESTION:,}: ask with a shorter card (keep the box's "
              "deciding part, the proposal, counts and strongest evidence)")


def replace_table(S, args, df: pd.DataFrame):
    """Written whole next to the table, then moved over it (the repo syncs at once: never a half-written file)."""
    out = Path(args.table)
    part = out.with_name(f".{out.name}.writing")
    write(S, df, part, S.TABLE_COLS, True)
    os.replace(part, out)


def may_drop(S, con) -> set[tuple]:
    """The keys a write may leave out: none, or what the spec's MAY_DROP names (texts gone from the tally)."""
    return keys(S, con.sql(S.MAY_DROP).df()) if hasattr(S, "MAY_DROP") else set()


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
    lost = old - new - may_drop(S, con)
    if lost:
        sys.exit(f"{len(lost)} row(s) of the table would be lost: not written")
    if (new - old) - tally:
        sys.exit(f"{len((new - old) - tally)} new key(s) not in the tally: not written")
    replace_table(S, args, df)
    print(f"wrote {args.table}: {len(old & new)} rows kept, {len(new - old)} added, "
          + (f"{len(old - new)} dropped, " if old - new else "") + f"{len(df)} in all")


def report(S, con):
    """The spec's REPORT queries (m, now the written table, against h, the table at HEAD); exit 1 if a row is gone."""
    if table_changed(S) is False:
        print("the table is the same as HEAD: nothing was written (run --write first)")
    titled(con, S.REPORT)
    lost = keys(S, con.sql("SELECT * FROM h").df()) - keys(S, con.sql("SELECT * FROM m").df()) - may_drop(S, con)
    print(f"lost: {len(lost)} row(s) at HEAD not in the table" + (" that are in the tally" if hasattr(S, "MAY_DROP") else ""))
    if lost:
        sys.exit("STOP: rows were lost; the table must keep every row it had")


def ran_as_test(args) -> bool:
    """The engine log of the tally's run says it was a --test run."""
    log = find_log(Path(args.tally))
    meta = log_utils.parse_header(log.read_text(encoding="utf-8", errors="replace")) if log else []
    return "test=True" in dict(meta).get("args", "").split()


def check_size(S, args, con):
    """Stop on a tally that looks like a partial run's (its counts would replace the table's, and its missing texts be
    dropped): a --test run always; one much smaller than the table at HEAD until --accept-tally."""
    if ran_as_test(args):
        sys.exit("STOP: the tally's engine run was a --test run: its counts are partial; nothing reviewed or written")
    old, new, decided, unmatched = con.sql(S.SIZE).fetchone()
    fall, lost = (old - new) / old if old else 0, unmatched / decided if decided else 0
    if fall <= S.MAX_FALL and lost <= S.MAX_FALL:
        return
    accepted = Path(args.work) / "accepted_tally.txt"
    sha = refs_lock.sha256(Path(args.tally))
    if args.accept_tally:
        accepted.write_text(sha + "\n")
        return print(f"accepted: {args.tally}")
    if accepted.exists() and accepted.read_text().strip() == sha:
        return
    gone = con.sql(S.BIGGEST_GONE).df()
    sys.exit(f"STOP: is this tally from a partial run? (limit {S.MAX_FALL:.0%})\n"
             f"  rows:           {old:,.0f} in the table, {new:,.0f} in the tally ({-fall:+.1%})\n"
             f"  decided texts:  {unmatched:,} of {decided:,} gone with nothing like them ({lost:.1%})\n"
             + (f"the biggest gone:\n{gone.to_string(index=False, justify='left', max_colwidth=90)}\n" if len(gone) else "")
             + "Nothing reviewed or written. If the user says it is a full run: --accept-tally")


def preview(S, args, con):
    for name, title, sql in S.PREVIEW:
        df = save_batch(S, con.sql(sql).df().fillna(S.NA).astype(str), Path(args.work), name)
        print(f"== {title}: {len(df)}")
        if len(df):
            show(df.head(40))
            print(f"all of them: {Path(args.work) / f'{name}.tsv'}")
        print()


def drop_gone(S, args):
    """List or drop the gone texts kept for an answer. Reads only the table."""
    df = read(S, args.table)
    con = duckdb.connect()
    con.register("m", df)
    left = con.sql(f"SELECT * FROM m WHERE {S.LEFTOVER}").df()
    print(f"{len(left)} gone text(s) kept for an answer")
    if left.empty:
        return
    show(left)
    if args.drop_gone != "now":
        return print("nothing dropped (--drop-gone now)")
    if len(decisions(S, Path(args.work))):
        sys.exit("answers or passes are waiting: write and commit the review first; nothing dropped")
    gone = keys(S, left)
    replace_table(S, args, df[[k not in gone for k in df[S.KEY].itertuples(index=False, name=None)]])
    print(f"dropped {len(left)}, {len(df) - len(left)} rows left")


def show(df: pd.DataFrame):
    with pd.option_context("display.max_rows", 500, "display.max_colwidth", 90, "display.width", 250):
        print(df.to_string(index=False, justify="left", max_colwidth=120) if len(df) else "(no rows)")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0], epilog=__doc__.split("\n", 2)[2],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--spec", required=True, help="the skill's spec.py")
    ap.add_argument("--table", help="the table read as view m (default: the spec's table, with h the one at HEAD; else h is this table)")
    ap.add_argument("--tally", help="the learner's tally (required, except with --decide)")
    ap.add_argument("--work", help="decisions folder (default: the spec's)")
    ap.add_argument("--save", metavar="NAME", help="save the result as <work>/NAME.tsv with a k column")
    ap.add_argument("--todo", action="store_true", help="what is to review, and the spec's other checks")
    ap.add_argument("--next", nargs="?", const="", metavar="PASS", help="the next entry of a pass, saved as the batch")
    ap.add_argument("--write", action="store_true", help="write the table back (answers applied, counts refreshed)")
    ap.add_argument("--report", action="store_true", help="the written table against HEAD; exit 1 if a row is lost")
    ap.add_argument("--preview", action="store_true", help="what --write would drop, keep, copy and publish unread")
    ap.add_argument("--accept-tally", action="store_true", help="the user says this small tally is a full run's")
    ap.add_argument("--drop-gone", nargs="?", const="list", choices=["list", "now"],
                    help="list (now: drop) the gone texts kept for an answer")
    ap.add_argument("--decide", metavar="ANSWERS", help='answers for the saved batch: "1=<a> 2=<b> 3-5=<c>"')
    ap.add_argument("--run-info", action="store_true", help="the engine run the tally comes from (its log next to it)")
    ap.add_argument("--clear-passes", action="store_true", help="forget the passes: the passed entries come up again")
    ap.add_argument("--status", action="store_true", help="where the last review stands (answers, table vs HEAD)")
    ap.add_argument("--quiet", action="store_true", help="with --status: print nothing when the review is clean")
    ap.add_argument("--commit", metavar="RUN", help="commit the table alone as 'data: <table> from RUN' (body on stdin)")
    ap.add_argument("--note", nargs=2, action="append", metavar=("K", "TEXT"), help="NOTES for batch row K")
    ap.add_argument("--card", action="store_true", help="print the saved entry as a card (with --propose, --why)")
    ap.add_argument("--propose", help="the proposed answer, for --card (default: the spec's own, else ?)")
    ap.add_argument("--why", help="the proposal's source and reason, for --card")
    args = ap.parse_args()
    S = load_spec(args.spec)
    args.table = args.table or str(S.TABLE_FILE)
    args.work = args.work or S.WORK
    if args.status:  # reads only: no work folder made
        return show_status(S, args)
    Path(args.work).mkdir(parents=True, exist_ok=True)
    if args.decide:
        decide(S, args)
        if args.next is None:
            return
    if args.clear_passes:
        return clear_passes(S, args)
    if args.commit:
        return commit(S, args)
    if args.drop_gone:
        return drop_gone(S, args)
    if not args.tally:
        sys.exit(f"pass --tally <{S.TALLY_NAME}>")
    if args.run_info:
        return show_run_info(S, args)
    con = connect(S, args)
    if hasattr(S, "SIZE") and not args.report:  # --report comes after the write
        check_size(S, args, con)
        if args.accept_tally:
            return
    if args.todo:
        return titled(con, S.TODO)
    if args.next is not None:
        return next_entry(S, args, con)
    if args.card:
        return print_card(S, args, con)
    if args.preview:
        return preview(S, args, con)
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

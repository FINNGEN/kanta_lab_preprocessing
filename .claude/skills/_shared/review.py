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
plus the spec's views (usually dec, the evidence, and cand, what is left to review).

  review.py --spec S --tally T < query.sql        print the result (several statements, each ending in ';' at a line
                                                  end: each result printed; --save/--out take the last)
  review.py ... --save batch < query.sql          also save it as <work>/batch.tsv, numbered k = 1..n
  review.py --spec S --decide "1=<answer>"        record answers for the saved batch's rows ("1=a 2=b 3-5=c")
  review.py ... --decide "1=<a>" --note 1 "text"  ... with a NOTES text
  review.py --spec S --decide "1=pass"             pass the entry: skip it for now (a later answer replaces the pass)
  review.py --spec S --clear-passes                forget the passes, so the passed entries come up again
  review.py --spec S --status                      where the last review stands: answers and passes kept, whether the
                                                  table differs from HEAD (written, not committed), what to do next
  review.py --spec S --commit RUN < body.txt       commit the table alone as "data: <table> from RUN" (body on stdin;
                                                  not on master or a detached HEAD; never pushes), then move
                                                  decisions.tsv aside (decisions_<date>.tsv)
  review.py --spec S --tally T --run-info          the engine run the tally comes from: its log (<release>.log, in
                                                  the tally's folder or the one above), the run name, when the engine
                                                  ran, its code, and whether the reviewed table changed since
  review.py ... --out FILE < query.sql            write the result as the table (full column names, tab, LF, no quoting)
  review.py ... --card --propose <a> --why "..."  the saved entry (batch.tsv, k = 1) as a card: the key boxed, the
                                                  proposal under it, then the spec's evidence lines
"""
import argparse
import csv
import importlib.util
import io
import re
import subprocess
import sys
import textwrap
from pathlib import Path

import duckdb
import pandas as pd

from kanta import config, log_utils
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
    t = read(S, args.tally)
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


def table_changed(S) -> bool:
    """The table in the working tree differs from HEAD (staged or not)."""
    rel = S.TABLE_FILE.resolve().relative_to(config.REPO_DIR)
    return git("diff", "--quiet", "HEAD", "--", str(rel)).returncode != 0


def show_status(S, args):
    """Where the last review stands: answers and passes kept, whether the table differs from HEAD, what to do."""
    a = decisions(S, Path(args.work))
    passed = int((a[answer_col(S)] == PASS).sum())
    answered = len(a) - passed
    changed = table_changed(S)
    rel = S.TABLE_FILE.resolve().relative_to(config.REPO_DIR)
    print(f"answers:  {answered} answered, {passed} passed  ({Path(args.work) / 'decisions.tsv'})")
    print(f"table:    {rel} {'differs from HEAD (not committed)' if changed else 'same as HEAD'}")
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
    ap.add_argument("--decide", metavar="ANSWERS", help='answers for the saved batch: "1=<a> 2=<b> 3-5=<c>"')
    ap.add_argument("--run-info", action="store_true", help="the engine run the tally comes from (its log next to it)")
    ap.add_argument("--clear-passes", action="store_true", help="forget the passes: the passed entries come up again")
    ap.add_argument("--status", action="store_true", help="where the last review stands (answers, table vs HEAD)")
    ap.add_argument("--commit", metavar="RUN", help="commit the table alone as 'data: <table> from RUN' (body on stdin)")
    ap.add_argument("--note", nargs=2, action="append", metavar=("K", "TEXT"), help="NOTES for batch row K")
    ap.add_argument("--out", metavar="FILE", help="write the result as the table")
    ap.add_argument("--card", action="store_true", help="print the saved entry as a card (with --propose, --why)")
    ap.add_argument("--propose", default="?", help="the proposed answer, for --card")
    ap.add_argument("--why", help="the proposal's source and reason, for --card")
    args = ap.parse_args()
    S = load_spec(args.spec)
    args.table = args.table or str(S.TABLE_FILE)
    args.work = args.work or S.WORK
    Path(args.work).mkdir(parents=True, exist_ok=True)
    if args.decide:
        return decide(S, args)
    if args.clear_passes:
        return clear_passes(S, args)
    if args.status:
        return show_status(S, args)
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

    statements = [st for st in re.split(r";[ \t]*(?:\n|$)", sys.stdin.read()) if st.strip()]
    *before, last = statements or ["SELECT 'no query' AS error"]
    for st in before:  # several statements: each result printed (CREATE etc. print nothing), --save/--out take the last
        rel = con.sql(st)
        if rel is not None:
            show(rel.df())
    df = con.sql(last).df().fillna(S.NA).astype(str)
    if args.out:
        missing = [c for c in S.TABLE_COLS if c not in df.columns]
        if missing:
            sys.exit(f"--out needs the table's columns; missing {missing}")
        write(S, df, Path(args.out), S.TABLE_COLS, True)
        print(f"wrote {args.out} ({len(df)} rows)")
        return
    if args.save:
        df.insert(0, "k", [str(i) for i in range(1, len(df) + 1)])
        write(S, df, Path(args.work) / f"{args.save}.tsv", list(df.columns), False)
    show(df)


if __name__ == "__main__":
    main()

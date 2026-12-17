#!/usr/bin/env python3
"""Check that golden files and committed data tables change only in commits of their own.

A commit that modifies, deletes or renames-with-changes any file of one of these kinds may contain only files of that
kind:

  goldens  tests/**/*GOLDEN*                         (written by `pytest --update-goldens`; commit `goldens: <reason>`)
  data     src/kanta/**/data/** (not .py / .md),     (learned tables, external references with their lock, published
           src/kanta/refs/refs.lock.tsv, published/**  summaries; commit `data: <table> from <run or source>`)

Adding a new file of either kind together with the code that uses it is fine (a new golden test, a new table), and so
is a pure rename (moving a file unchanged). Merge commits are skipped. Only commits made after this script was first
committed are checked, so older history doesn't fail.

Usage:
  check_commits.py                       # origin/master..HEAD
  check_commits.py --staged              # the staged files, as the next commit (the pre-commit hook)
  check_commits.py BASE HEAD             # e.g. the CI event's range; BASE of all zeros (a new branch) means
                                         # the merge base with origin/master
Exit 1 when a commit breaks the rule.
"""
import argparse
import fnmatch
import subprocess
import sys

SCRIPT = "scripts/dev/check_commits.py"
ZERO = "0" * 40
KINDS = {
    "goldens": ["tests/*GOLDEN*"],
    "data": ["src/kanta/*/data/*", "src/kanta/*/*/data/*", "src/kanta/refs/refs.lock.tsv", "published/*"],
}
NOT_DATA = (".py", ".md")


def git(*args, repo="."):
    return subprocess.run(["git", "-C", repo, *args], check=True, capture_output=True, text=True).stdout


def kind_of(path):
    """goldens / data / None. fnmatch's * crosses '/', so tests/*GOLDEN* matches at any depth."""
    for kind, patterns in KINDS.items():
        if any(fnmatch.fnmatch(path, p) for p in patterns):
            if kind == "data" and path.endswith(NOT_DATA):
                return None
            return kind
    return None


def name_status(out):
    """[(status, path)] from --name-status lines: M / D / A / R<score>; for renames the new path."""
    return [(parts[0], parts[-1]) for parts in (line.split("\t") for line in out.splitlines() if line)]


def changes(sha, repo):
    return name_status(git("diff-tree", "--no-commit-id", "-r", "-M", "--name-status", sha, repo=repo))


def problem(files):
    """Why a commit with these changes breaks the rule, or None."""
    for kind in KINDS:
        touched = [p for s, p in files if kind_of(p) == kind and not (s == "A" or s == "R100")]
        if touched:
            others = [p for _, p in files if kind_of(p) != kind]
            if others:
                return (f"modifies {kind} ({', '.join(touched[:3])}{', …' if len(touched) > 3 else ''}) together with "
                        f"{len(others)} other file(s) ({', '.join(others[:3])}{', …' if len(others) > 3 else ''})")
    return None


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], epilog=__doc__.split("\n", 1)[1],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("base", nargs="?", default="origin/master", help="Start of the range, excluded (default: origin/master)")
    ap.add_argument("head", nargs="?", default="HEAD", help="End of the range (default: HEAD)")
    ap.add_argument("--repo", default=".", help="Repository (default: the current folder)")
    ap.add_argument("--staged", action="store_true", help="check the staged files as the next commit (pre-commit hook)")
    args = ap.parse_args(argv)

    if args.staged:
        why = problem(name_status(git("diff", "--cached", "-M", "--name-status", repo=args.repo)))
        if why:
            print(f"the staged commit {why}.\nSplit it: commit the code first (git restore --staged <table>), then the "
                  "goldens / data tables in a commit of their own (`goldens: <reason>`, `data: <table> from <run or "
                  "source>`).")
        return 1 if why else 0

    base = args.base
    known = subprocess.run(["git", "-C", args.repo, "cat-file", "-e", f"{base}^{{commit}}"], capture_output=True)
    if base == ZERO or not base or known.returncode != 0:  # a new branch, or a force push's old head that is gone
        base = git("merge-base", "origin/master", args.head, repo=args.repo).strip()
    added = git("log", "--diff-filter=A", "--format=%H", args.head, "--", SCRIPT, repo=args.repo).split()
    if not added:
        print(f"{SCRIPT} is not committed in {args.head}: nothing to check yet")
        return 0
    start = added[-1]  # the first commit that added the script
    in_range = git("rev-list", "--no-merges", f"{base}..{args.head}", repo=args.repo).split()
    after = set(git("rev-list", "--no-merges", "--ancestry-path", f"{start}..{args.head}", repo=args.repo).split()) | {start}
    todo = [c for c in in_range if c in after]

    bad = []
    for sha in reversed(todo):
        why = problem(changes(sha, args.repo))
        if why:
            subject = git("log", "-1", "--format=%s", sha, repo=args.repo).strip()
            bad.append(f"{sha[:10]} {subject}\n    {why}")
    short = lambda ref: git("rev-parse", "--short=10", ref, repo=args.repo).strip()
    print(f"{len(todo)} commit(s) checked ({short(base)}..{short(args.head)}), {len(bad)} break the rule")
    for b in bad:
        print(b)
    if bad:
        print("\nSplit them: the code first, then the goldens / data tables in a commit of their own "
              "(`goldens: <reason>` with the column diff, `data: <table> from <run or source>`).")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())

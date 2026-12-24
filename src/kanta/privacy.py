"""Privacy gating for everything published from the Kanta data: every number covers at least MIN_N distinct people.

People are counted with sketches: each aggregate row carries the SKETCH smallest distinct person hashes of its rows,
which merge exactly for the ">= MIN_N people" test (merge_sketch). Secondary suppression (suppress_group,
cross_suppress), shares that can't be differenced (share_ok, share_cells), pooled bins (pool_adjacent, safe_bins), and
the last check before a TSV is written (publish_tsv, small_counts). Below the threshold: BELOW.

MIN_N (5) is fixed for everything published; only the privacy scan's --min-n can raise it, for a stricter scan.
"""
import os
import re
from pathlib import Path

import numpy as np
import pandas as pd


BELOW = "BELOW_THRESHOLD"


# Every aggregate that reaches an output carries a people sketch: the (up to) MIN_N smallest distinct person hashes of
# its rows (`p`, or `p_<kind>` in cells). Sketches merge exactly for the "at least MIN_N people" test (the MIN_N
# smallest of a union are among the MIN_N smallest of its parts), so any period, year or lab total can be checked
# without going back to the rows. Rows without a person count as nobody (they never make a cell publishable).
SKETCH = 5  # sketch size: the largest --min-n that can be checked


def sig_round(x, digits=6):
    """SQL: x rounded to `digits` significant digits (0 and null as they are, negatives by their size). A fixed number of
    decimals turns the limits of a concept with tiny harmonized values (e.g. pmol/l as mmol/L, x 1e-9) into 0, and then
    a value over its limit into inf."""
    return (f"(case when {x} is null or {x} = 0 then {x} "
            f"else round({x}, ({digits} - floor(log10(abs({x}))))::int) end)")


def sketch_sql(keys, src, where="true", extra=""):
    """Counts and a people sketch per `keys` from `src`, in two stages (one row per key x person first, a plain
    group-by that spills; then the bottom-SKETCH distinct persons): no per-group distinct state."""
    k = ", ".join(keys)
    return f"""with d as (select {k}, f, count(*) n {extra} from {src} where {where} group by all)
               select {k}, sum(n)::bigint n, min(f, {SKETCH}) filter (where f is not null) p from d group by all"""


def _explode(df, keys, col):
    e = df[keys + [col]].explode(col)
    return e[e[col].notna()].drop_duplicates()


def merge_sketch(df, keys, col="p"):
    """One merged sketch per `keys`: the SKETCH smallest distinct persons (vectorised: no Python call per group)."""
    e = _explode(df, keys, col).sort_values(col, kind="stable")
    e = e[e.groupby(keys, sort=False).cumcount() < SKETCH]
    return e.groupby(keys)[col].agg(list)


def has_ids(s):
    """True for a sketch with persons in it: a list or array (a missing one is None, NaN or pd.NA, depending on how
    parquet and pandas read it)."""
    return s is not None and not (pd.api.types.is_scalar(s) and pd.isna(s))


def pset(sketches):
    """The persons of some sketches (an iterable of arrays / lists / None), as a set."""
    out = set()
    for s in sketches:
        if has_ids(s):
            out.update(int(x) for x in s)
    return out


def npeople(sketches):
    """The distinct persons of some sketches (exact up to SKETCH: enough for the >= MIN_N test)."""
    return len(pset(sketches))


def pub(people_n):
    """A count (or statistic) is publishable when it covers >= MIN_N people."""
    return np.asarray(people_n) >= MIN_N


def share_ok(k, pk, c, pc):
    """A share k / (k + c) is publishable when both the part and the rest are empty or cover >= MIN_N people (so
    neither can be worked out as a small group). k, c: rows; pk, pc: people. Works on arrays."""
    k, pk, c, pc = (np.asarray(x, float) for x in (k, pk, c, pc))
    return ((k == 0) | (pk >= MIN_N)) & ((c == 0) | (pc >= MIN_N))


def pool_adjacent(cells, key, clip=False):
    """Adjacent cells (sorted by `key`; columns `key`, n and a sketch p) pooled until each pool covers >= MIN_N
    people; a short tail joins the last pool. A DataFrame lo, hi (the first and last key of each pool), n; empty when
    all cells together cover fewer than MIN_N people. For plots (histogram bins, years): every bar covers >= MIN_N
    people and no row is left out, so there is no remainder to work out. clip (value bins): the outer edges move in
    to the first / last cell with >= MIN_N people at or beyond it, so no drawn edge shows where a few people's
    extreme values lie (their rows pile into the edge pool)."""
    out, cur, ids = [], None, set()
    d = cells.sort_values(key)
    if clip:  # the innermost cells from each end at which MIN_N people are reached
        edge = []
        for part in (d, d.iloc[::-1]):
            seen, hit = set(), None
            for k, p in zip(part[key], part["p"]):
                if has_ids(p):
                    seen.update(int(x) for x in p)
                if len(seen) >= MIN_N:
                    hit = k
                    break
            edge.append(hit)
    for k, n, p in zip(d[key], d["n"], d["p"]):
        if cur is None:
            cur, ids = [k, k, 0], set()
        cur[1] = k
        cur[2] += int(n)
        if has_ids(p):
            ids.update(int(x) for x in p)
        if len(ids) >= MIN_N:
            out.append(cur)
            cur = None
    if cur is not None and out:
        out[-1][1] = cur[1]
        out[-1][2] += cur[2]
    if clip and out and edge[0] is not None:
        lo_s, hi_s = edge
        out[0][0] = max(out[0][0], min(lo_s, out[0][1]))
        out[-1][1] = min(out[-1][1], max(hi_s, out[-1][0]))
    return pd.DataFrame(out, columns=["lo", "hi", "n"])


def suppress_group(cells, ok):
    """Secondary suppression within one set of shares that add up (e.g. a lab's hours): when the hidden cells together
    cover 1..MIN_N-1 people (so their total could be worked out from the shown ones), hide the next smallest cells
    until they cover >= MIN_N people. `cells`: DataFrame with n and p; `ok`: bool array; returns the new ok."""
    ok = np.asarray(ok, bool).copy()
    order = np.argsort(cells["n"].to_numpy(), kind="stable")
    while True:
        hid = cells[~ok]
        k = len(pset(hid["p"])) if len(hid) else 0
        if (hid["n"].sum() == 0 if len(hid) else True) or k >= MIN_N or ok.sum() == 0:
            return ok
        nxt = next(i for i in order if ok[i])
        ok[nxt] = False


MIN_N = 5  # every published number covers >= MIN_N people


def safe_bins(d):
    """The lowest and highest value bins a plot may show for one SP's values (b, n, p sketches): at least MIN_N people
    have values at or below the first and at or above the second, so no drawn quantile sits among fewer people. None
    when the SP covers too few people."""
    d = d.sort_values("b")
    out = []
    for part in (d, d.iloc[::-1]):
        seen = set()
        hit = None
        for b, p in zip(part["b"], part["p"]):
            if has_ids(p):
                seen.update(int(x) for x in p)
            if len(seen) >= MIN_N:
                hit = b
                break
        out.append(hit)
    lo, hi = out
    return None if lo is None or hi is None or lo > hi else (lo, hi)


def share_cells(c, keys, top=None):
    """Shares within each `keys` group of cells (n, p sketch): a group is published (pub) when it covers >= MIN_N
    people; a cell's share when it and the rest of its group are each nobody or >= MIN_N people (and, with `top`, it is
    among the group's `top` largest), then secondary suppression within the group (the hidden cells together nobody or
    >= MIN_N people), so that no hidden share is 100 minus the shown ones. Vectorised over all groups at once: the
    people of a cell's rest are the group's people less those in no other cell of the group; only the groups that need
    secondary suppression go through suppress_group one by one."""
    if c.empty:
        return c.assign(ok=False, pct=np.nan, pub=False)
    c = c.copy()
    c["_g"] = c.groupby(keys, sort=False).ngroup() if keys else 0
    c = c.sort_values(["_g", "n"], ascending=[True, False], kind="stable").reset_index(drop=True)
    c["_i"] = np.arange(len(c))
    e = c[["_g", "_i", "p"]].explode("p")
    e = e[e["p"].notna()].astype({"p": "uint64"}).drop_duplicates(["_i", "p"])
    e["k"] = e.groupby(["_g", "p"])["_i"].transform("size")  # in how many cells of its group a person is
    n_cell = e.groupby("_i").size().reindex(c["_i"], fill_value=0).to_numpy()
    n_group = e.drop_duplicates(["_g", "p"]).groupby("_g").size().reindex(c["_g"], fill_value=0).to_numpy()
    only_here = e[e["k"] == 1].groupby("_i").size().reindex(c["_i"], fill_value=0).to_numpy()
    tot = c.groupby("_g")["n"].transform("sum").to_numpy()
    pub = n_group >= MIN_N
    rank = c.groupby("_g").cumcount().to_numpy()
    ok = pub & share_ok(c["n"], n_cell, tot - c["n"].to_numpy(), n_group - only_here) & \
        (True if top is None else rank < top)
    ok = np.asarray(ok, dtype=bool)
    # secondary suppression, only where the hidden cells of a published group cover 1..MIN_N-1 people
    hid = e[~ok[e["_i"].to_numpy()]].drop_duplicates(["_g", "p"]).groupby("_g").size()
    hid_n = c.loc[~ok].groupby("_g")["n"].sum()
    need = [g for g in hid_n.index if hid_n[g] > 0 and hid.get(g, 0) < MIN_N and pub[c["_g"].to_numpy() == g].any()]
    for g in need:
        ix = np.flatnonzero(c["_g"].to_numpy() == g)
        ok[ix] = suppress_group(c.iloc[ix][["n", "p"]].reset_index(drop=True), ok[ix])
    return c.assign(ok=ok, pct=100 * c["n"] / tot, pub=pub).drop(columns=["_g", "_i"])


def cross_suppress(t, col="cls"):
    """Shares within groups (share_cells output: n, p, ok, pub and the class `col`), also suppressed across the groups:
    per class, a total over all the groups (shown elsewhere) minus the shown groups' cells leaves the hidden cells and
    the groups too small to list, so those must cover nobody or >= MIN_N people; the smallest shown cells of that
    class are hidden until they do."""
    t = t.copy()
    t["ok"] = t["ok"] & t["pub"]
    for _, ix in t.groupby(col).groups.items():
        g = t.loc[ix].sort_values("n")
        while True:
            h = g[~g["ok"]]
            if not (len(h) and h["n"].sum() > 0 and len(pset(h["p"])) < MIN_N and g["ok"].any()):
                break
            g.loc[g[g["ok"]].index[0], "ok"] = False
        t.loc[g.index, "ok"] = g["ok"]
    return t


def publish_tsv(df, path, count_cols=("rows",)):
    """Write a table for export, after a last check that no count in it is 1..MIN_N-1 rows: the `count_cols` and any
    "<k> of <n> values / rows" in its text (k and n - k). The people gates upstream are stricter (>= MIN_N people
    implies >= MIN_N rows), so this never fires unless something upstream is wrong; then nothing is written."""
    bad = small_counts(df, count_cols)
    if bad:
        raise SystemExit(f"{path}: not written, {len(bad)} cell(s) under {MIN_N}: {', '.join(bad[:5])}")
    tmp = Path(str(path) + ".part")
    df.to_csv(tmp, sep="\t", index=False, float_format="%.4g")
    os.replace(tmp, path)


def small_counts(df, count_cols=("rows",)):
    """The cells of `df` that give a count of 1..MIN_N-1 away: in the `count_cols`, and "<k> of <n> values / rows" in
    its text (k or n - k). Empty when the table is safe to publish."""
    bad = []
    for c in count_cols:
        if c in df.columns:
            v = pd.to_numeric(df[c], errors="coerce")
            bad += [f"{c}={int(x)}" for x in v[(v >= 1) & (v < MIN_N)]]
    pat = re.compile(r"(\d+) of (\d+) (?:values|rows)")
    for c in df.columns:
        if not pd.api.types.is_numeric_dtype(df[c]):
            for txt in df[c].dropna().astype(str):
                for k, n in pat.findall(txt):
                    k, n = int(k), int(n)
                    if 1 <= k < MIN_N or 1 <= n - k < MIN_N:
                        bad.append(f"{c}: '{k} of {n}'")
    return bad


# --- Scan: the last check on files before they are committed or published -------------------------------------------
# Finds count columns by name and reports every cell that is a count of 1..MIN_N-1, by position only (never the value),
# so the report itself is safe to paste. A count of rows under MIN_N is always a breach (people <= rows); a count of
# people under MIN_N hidden behind >= MIN_N rows, and back-calculation from totals or shares, need the people gates
# upstream: the scan can't see them.

COUNT_COL = re.compile(r"^(n|cnt|count|rows|people|npeople|subjects|n_.+|.+_(n|cnt|count|records|subjects|people|rows))$",
                       re.I)
NOT_COUNT = re.compile(r"^(ratio|pct|share|frac|prop|mean|median)", re.I)
TABLE_SUFFIXES = {".tsv": "\t", ".txt": "\t", ".csv": ","}
EMBEDDED_COUNT = re.compile(r"""["']?([A-Za-z_][A-Za-z0-9_]*)["']?\s*:\s*(\d+)(?![\d.])""")  # "n_subjects": 3 in page JSON / JS
K_OF_N = re.compile(r"(\d+) of (\d+) (?:values|rows|people)")


# What a free text may carry that must not be public, whatever the number of people behind it: dates (the event dates of
# the data are shifted, the ones written in a text are not), phone numbers, half-masked names. Regexes for both Python
# and duckdb. A name in plain words isn't found: that takes reading.
_DAY, _MONTH, _YEAR = "(?:0?[1-9]|[12][0-9]|3[01])", "(?:0?[1-9]|1[0-2])", "(?:19|20)[0-9]{2}"
_DD, _MM = "(?:0[1-9]|[12][0-9]|3[01])", "(?:0[1-9]|1[0-2])"
_NAME = "[A-ZÅÄÖ][a-zåäöé]{2,}"
_TITLE = "(?:dos|prof|erikoisl|sairaala|mikrobiologi|kemisti|ylil|LL|LT)"
PERSONAL = {
    "personal ID": r"\b[0-9]{6}[-+A-FU-Y][0-9]{3}[0-9A-Z]\b",  # starts with the birth date: before "date"
    "date": rf"(?:^|[^0-9.,])(?:{_DAY}\.{_MONTH}\.(?:19|20)?[0-9]{{2}}|{_DAY}[/-]{_MONTH}[/-]{_YEAR}|{_YEAR}-{_MM}-{_DD}"
            rf"|{_DD}{_MM}(?:19|20)?[0-9]{{2}}|{_YEAR}{_MM}{_DD})(?:[^0-9]|$)",
    "phone number": r"(?i:\b(?:puh|puhelin|tel|gsm)\b)[^0-9]{0,4}[0-9][0-9 -]{4,}|\b0[0-9]{1,2}[ -][0-9]{3}[ -]?[0-9]{2,4}\b|\+358",
    "name": rf"\((?:NNNNN {_NAME}|{_NAME} NNNNN)\)|(?:{_NAME} NNNNN|NNNNN {_NAME}|{_NAME} {_NAME}), ?{_TITLE}",
    "email": r"[0-9A-Za-z_.]+@[0-9A-Za-z_]+\.[a-z]",
}


def personal(text) -> str:
    """What the text seems to carry (the first of PERSONAL), or ''."""
    return next((k for k, p in PERSONAL.items() if re.search(p, str(text))), "")


def personal_sql(x) -> str:
    """The same for a duckdb column."""
    return "case " + " ".join(f"when regexp_matches({x}, '{p}') then '{k}'" for k, p in PERSONAL.items()) + " else '' end"


def is_count_column(name) -> bool:
    name = str(name).strip()
    return bool(COUNT_COL.match(name)) and not NOT_COUNT.match(name)


def _small(v) -> bool:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return False
    return x.is_integer() and 1 <= x < MIN_N


def _rows(ix, limit=5) -> str:
    ix = [str(i) for i in ix]
    return ", ".join(ix[:limit]) + (", …" if len(ix) > limit else "")


def scan_table(df, name="table") -> list[str]:
    """Findings for a table: count columns with cells of 1..MIN_N-1, "<k> of <n> rows" text that gives one away, and
    dates, phone numbers, names... (PERSONAL) in the free-text columns (named ..free_text..).
    Row numbers are 1-based data rows (the header is not counted)."""
    out = []
    for c in df.columns:
        if is_count_column(c):
            bad = [i + 1 for i, v in enumerate(df[c].tolist()) if _small(v)]
            if bad:
                out.append(f"{name}: column {c}: {len(bad)} cell(s) under {MIN_N} (rows {_rows(bad)})")
    for c in df.columns:
        bad = sorted({i + 1 for i, txt in enumerate(df[c].tolist()) if isinstance(txt, str)
                      for k, n in K_OF_N.findall(txt) if _small(k) or _small(int(n) - int(k))})
        if bad:
            out.append(f"{name}: column {c}: {len(bad)} text cell(s) with 'k of n' under {MIN_N} (rows {_rows(bad)})")
        if "free_text" in str(c).lower():  # a reference text is no place for personal data: "1.1.2020 alkaen" is fine
            what = [(i + 1, personal(txt)) for i, txt in enumerate(df[c].tolist())]
            for kind in PERSONAL:
                bad = [i for i, k in what if k == kind]
                if bad:
                    out.append(f"{name}: column {c}: {len(bad)} text(s) with a {kind} (rows {_rows(bad)})")
    return out


def _scan_json(obj, where, out):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if is_count_column(k) and not isinstance(v, bool) and isinstance(v, (int, float)) and _small(v):
                out.append(f"{where}.{k}")
            else:
                _scan_json(v, f"{where}.{k}", out)
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            _scan_json(v, f"{where}[{i}]", out)


def scan_file(path) -> list[str]:
    """Findings for one file: a table (.tsv/.txt/.csv, optionally .gz), JSON, or a page (.html/.js: counts in its
    embedded data). Other files are skipped. An unreadable table is a finding (fail closed)."""
    import json
    path = Path(path)
    suffixes = [s.lower() for s in path.suffixes]
    kind = suffixes[-2] if suffixes[-1:] == [".gz"] and len(suffixes) > 1 else (suffixes[-1] if suffixes else "")
    if kind in TABLE_SUFFIXES:
        try:
            df = pd.read_csv(path, sep=TABLE_SUFFIXES[kind], dtype=str, keep_default_na=False, quoting=3,
                             escapechar="\\", encoding_errors="replace")
        except Exception as e:  # noqa: BLE001 - any parse failure means the file was not checked
            return [f"{path}: could not be read as a table ({type(e).__name__}: {e})"]
        return scan_table(df, str(path))
    if kind == ".json":
        found = []
        try:
            _scan_json(json.loads(path.read_text(encoding="utf-8")), "$", found)
        except ValueError as e:
            return [f"{path}: could not be read as JSON ({e})"]
        return [f"{path}: {len(found)} count(s) under {MIN_N} at {_rows(found)}"] if found else []
    if kind in (".html", ".htm", ".js"):
        text = path.read_text(encoding="utf-8", errors="replace")
        found = [text.count("\n", 0, m.start()) + 1 for m in EMBEDDED_COUNT.finditer(text)
                 if is_count_column(m.group(1)) and _small(m.group(2))]
        return [f"{path}: {len(found)} embedded count(s) under {MIN_N} (lines {_rows(found)})"] if found else []
    return []


def default_scan_paths() -> list[Path]:
    """What has left, or will leave, the secure environment through the repository: published/ and every data/ folder
    of the package (the committed tables the engine and the tools read)."""
    from kanta import config
    package = Path(config.__file__).parent
    return [config.PUBLISHED_DIR] + sorted(p for p in package.rglob("data") if p.is_dir())


def scan_paths(paths) -> tuple[list[str], int]:
    """Findings for files and folders (recursively), and how many files were checked."""
    findings, n = [], 0
    for p in map(Path, paths):
        files = sorted(f for f in p.rglob("*") if f.is_file()) if p.is_dir() else [p]
        for f in files:
            if "__pycache__" in f.parts or f.suffix == ".py":
                continue
            n += 1
            findings += scan_file(f)
    return findings, n


def main(argv=None):
    global MIN_N
    import argparse
    ap = argparse.ArgumentParser(
        prog="python -m kanta.privacy",
        description="Scan files for counts under the publication threshold before they are committed or published.",
        epilog="Count columns are found by name (n, n_*, *_n, count, *_records, *_subjects, *_people, rows, ...; not "
               "ratio/pct/share). Free-text columns (*free_text*) are also checked for dates, phone numbers, "
               "half-masked names, emails and personal IDs. Findings name the file, column and row numbers, never the values. Exit 1 on any "
               "finding. Not detected: people under the threshold behind enough rows, and back-calculation from "
               "totals or shares: those need the people gates upstream.")
    ap.add_argument("command", choices=["scan"], help="scan: check the files")
    ap.add_argument("paths", nargs="*", type=Path,
                    help="Files or folders (default: published/ and every data/ folder of the package)")
    ap.add_argument("--min-n", type=int, default=MIN_N, help=f"Threshold (default: {MIN_N}; never lower for publishing)")
    args = ap.parse_args(argv)
    MIN_N = max(args.min_n, 5)
    paths = args.paths or default_scan_paths()
    findings, n = scan_paths(paths)
    for f in findings:
        print(f)
    print(f"{n} file(s) scanned, {len(findings)} finding(s): " + ("NOT safe to publish" if findings else "ok"))
    return 1 if findings else 0


if __name__ == "__main__":
    raise SystemExit(main())

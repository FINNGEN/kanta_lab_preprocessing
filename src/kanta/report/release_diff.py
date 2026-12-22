"""Compare two engine runs on the same input: one HTML report (figures embedded) with what changed and why.

  python -m kanta.report.release_diff --old <old>.parquet --new <new>.parquet [--out release_diff] [--prefix NAME]

--old / --new take an engine main output or a _RELEASE parquet (its column names are read through
config.OUTPUT_COLUMNS); the run's <prefix>_errors.parquet next to it is used when it is there (--old-errors /
--new-errors give it elsewhere, e.g. in the WDL, where every input is in a folder of its own). A section that needs a
column one of the two files doesn't have (the release has no post-injection unit, conversion factor or limit source)
says so and is left out.

Sections:
  1. Overview          rows, people, errors by reason
  2. OMOP concepts     per concept: people, rows, and rows with a value, a unit, a harmonised value, an outcome, an
                       imputed outcome, a reference limit, and rows failing QC; new / old ratios, concepts that appeared or disappeared (what)
  3. Mapping           per test x unit after primary injection, its most common mapping: OMOP concept, cleaned unit,
                       harmonised unit, conversion factor; and its rows, harmonised values, failed QC (why)
  4. Reference limits  rows by limit source, tests whose limit rows changed, high limits of 0 under a positive low one

  5. Verdict           per field, the rows and tests that changed (summary.json "verdict"); with --expect /
                       --expect-tests, every change outside the plan is listed as unexpected and the exit code is 1

Writes to --out: <prefix>_release_diff.html (prefix: the --new file's name), its figures (*.png, only those with something to show), omop_counts.tsv, pairs.tsv (changed pairs) and summary.json.

Verdict, for checking an engine change against its plan (the WDL runs without --expect, the skills with it):
  --expect unit,omop          only these fields may change (none: nothing may change, e.g. a refactor)
  --expect-tests B-HB,P-CRP   changes only in these tests (TEST_NAME_ABBREVIATION)
Fields: rows (a pair's row count, or rows in one run only), unit_post_inj (unit after primary injection), unit
(cleaned MEASUREMENT_UNIT), omop, harmonised_unit, harmonised_value, factor (conversion factor), qc (QC_PASS),
imputed_outcome (rows mode only). Two modes (--mode, default auto: rows up to --rows-limit rows, else pairs):
  rows   joins the two runs on ROWID: every row's old and new values (small inputs: synthetic sets, --test runs)
  pairs  the Mapping section's pairs (group-bys only, memory-safe on a full run); a value change inside a pair is seen
         only through its conversion factor and counts
The verdict needs the engine main outputs (a _RELEASE parquet has no post-injection unit).
Every table has counts per concept or test, some of few people: the report stays in the secure environment.
Memory: plain group-bys (people as key x person, then key), which spill to <out>/tmp; no count(distinct).
"""
import argparse
import base64
import html
import json
import shutil
import time
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from kanta.engine import reference_data  # noqa: E402
from kanta.runs import add_duckdb_args, duckdb_connect, elapsed_log, input_column  # noqa: E402

# short name -> engine output column; the release spelling comes from config.OUTPUT_COLUMNS
COLS = {
    "f": "FINNGENID", "test": "TEST_NAME_ABBREVIATION", "post": "cleaned-post-inj::MEASUREMENT_UNIT",
    "unit": "MEASUREMENT_UNIT", "v": "MEASUREMENT_VALUE", "omop": "harmonization_omop::OMOP_ID",
    "hu": "harmonization_omop::MEASUREMENT_UNIT", "hv": "harmonization_omop::MEASUREMENT_VALUE",
    "cf": "harmonization_omop::CONVERSION_FACTOR", "qc": "QC_PASS", "outcome": "TEST_OUTCOME",
    "imp": "imputed::TEST_OUTCOME", "lo": "REFERENCE_RANGE_LOWER_VALUE", "hi": "REFERENCE_RANGE_UPPER_VALUE",
    "ref_src": "REFERENCE_RANGE_SOURCE", "row_id": "ROWID",
}
# per OMOP concept: name -> SQL over one run's rows (people are counted separately)
MEASURES = {
    "rows": "count(*)",
    "rows with a value": "count(v)",
    "rows with a unit": "count(unit)",
    "rows with a harmonised value": "count(hv)",
    "rows with an outcome": "count(outcome)",
    "rows with an imputed outcome": "count(imp)",
    "rows failing QC": "count(*) filter (where qc = '0')",
    "rows with a reference limit": "count(*) filter (where lo is not null or hi is not null)",
}
NEEDS = {"mapping": ["test", "post", "unit", "omop", "hu", "cf"], "reference": ["test", "lo", "hi", "ref_src"]}
TOP = 25


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], epilog=__doc__.split("\n", 1)[1],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--old", type=Path, required=True, help="Engine main output or _RELEASE parquet of the old run")
    ap.add_argument("--new", type=Path, required=True, help="Engine main output or _RELEASE parquet of the new run")
    ap.add_argument("--old-errors", type=Path, help="The old run's _errors parquet (default: next to --old)")
    ap.add_argument("--new-errors", type=Path, help="The new run's _errors parquet (default: next to --new)")
    ap.add_argument("--out", type=Path, default=Path("release_diff"), help="Output folder (default: ./release_diff)")
    ap.add_argument("--prefix", help="HTML name: <prefix>_release_diff.html (default: the --new file's name, "
                                     "without .parquet and _RELEASE)")
    add_duckdb_args(ap)
    ap.add_argument("--test", action="store_true", help="Only the people whose FINNGENID hashes to 0 mod 30 (quick check)")
    ap.add_argument("--expect", help="Fields allowed to change, comma-separated, or none (see above); others: exit 1")
    ap.add_argument("--expect-tests", help="Tests allowed to change, comma-separated; changes in others: exit 1")
    ap.add_argument("--mode", choices=["auto", "rows", "pairs"], default="auto", help="Verdict mode (default: auto)")
    ap.add_argument("--rows-limit", type=int, default=5_000_000,
                    help="auto: pairs mode above this many rows (default: 5M)")
    args = ap.parse_args(argv)
    args.expect = None if args.expect is None else (
        [] if args.expect.strip().lower() == "none" else [f.strip() for f in args.expect.split(",") if f.strip()])
    args.expect_tests = None if args.expect_tests is None else [x.strip() for x in args.expect_tests.split(",") if x.strip()]
    if unknown := sorted(set(args.expect or []) - set(FIELDS)):
        ap.error(f"--expect: unknown field(s) {unknown}; fields: {', '.join(FIELDS)}")
    args.prefix = args.prefix or args.new.stem.removesuffix("_RELEASE")
    if args.old.resolve() == args.new.resolve():
        ap.error(f"--old and --new are the same file: {args.new}")
    for name in ("old_errors", "new_errors"):
        if getattr(args, name) is not None and not getattr(args, name).is_file():
            ap.error(f"--{name.replace('_', '-')}: no such file: {getattr(args, name)}")
    return args


class Run:
    """One run: a view <label> with the COLS short names, cleaned ('' and 'NA' -> null), and its errors file."""

    def __init__(self, con, path: Path, label: str, test: bool, errors: Path | None = None):
        self.path, self.label = path, label
        names = {r[0] for r in con.sql(f"describe select * from read_parquet('{path}')").fetchall()}
        self.col = {}
        for k, engine_name in COLS.items():
            if found := input_column(names, engine_name):
                self.col[k] = found
        if "f" not in self.col or "test" not in self.col:
            raise SystemExit(f"{path}: no FINNGENID or test name column: not an engine output or release")
        sel = ", ".join(f"{self._expr(k)} {k}" for k in COLS)
        where = f" where hash(\"{self.col['f']}\") % 30 = 0" if test else ""
        con.sql(f"create or replace view {label} as select {sel} from read_parquet('{path}'){where}")
        stem = path.stem[: -len("_RELEASE")] if path.stem.endswith("_RELEASE") else path.stem
        self.errors = errors or path.with_name(f"{stem}_errors.parquet")

    def _expr(self, k):
        if k not in self.col:
            return "null::varchar"
        return f"nullif(nullif(trim(cast(\"{self.col[k]}\" as varchar)), ''), 'NA')"

    def has(self, keys):
        return all(k in self.col for k in keys)


def fig_png(fig, out: Path, name: str) -> str:
    """Save the figure as <out>/<name>.png and return it as an <img> with the PNG embedded."""
    path = out / f"{name}.png"
    fig.savefig(path, dpi=110, bbox_inches="tight")
    plt.close(fig)
    return f'<img src="data:image/png;base64,{base64.b64encode(path.read_bytes()).decode()}" alt="{name}">'


def table(df: pd.DataFrame, top: int | None = TOP) -> str:
    if df.empty:
        return "<p class=note>none</p>"
    shown = df.head(top) if top else df
    more = f"<p class=note>{len(df) - len(shown):,} more rows in the TSV</p>" if len(shown) < len(df) else ""
    fmt = {c: (lambda x: f"{x:,.0f}" if pd.notna(x) else "") for c in shown.columns
           if pd.api.types.is_integer_dtype(shown[c]) or (pd.api.types.is_float_dtype(shown[c]) and "ratio" not in c)}
    return shown.to_html(index=False, border=0, na_rep="", formatters=fmt, escape=True) + more


def old_new(con, sql_old: str, sql_new: str, keys: list[str], value="n") -> pd.DataFrame:
    """Two runs' (keys, value) tables side by side: keys, old, new, diff."""
    o = con.sql(sql_old).df().rename(columns={value: "old"})
    n = con.sql(sql_new).df().rename(columns={value: "new"})
    m = o.merge(n, on=keys, how="outer")
    m[["old", "new"]] = m[["old", "new"]].fillna(0).astype("int64")
    m["diff"] = m["new"] - m["old"]
    return m


# --- 1. Overview -----------------------------------------------------------------------------------------------------
def overview(con, old: Run, new: Run):
    def stats(r):
        rows = con.sql(f"select count(*) from {r.label}").fetchone()[0]
        people = con.sql(f"select count(*) from (select f from {r.label} where f is not null group by f)").fetchone()[0]
        errors = con.sql(f"select count(*) from read_parquet('{r.errors}')").fetchone()[0] if r.errors.exists() else None
        return {"rows": rows, "people": people, "errors": errors}

    s = {"old": stats(old), "new": stats(new)}
    tab = pd.DataFrame([{"": k, "old": s["old"][k], "new": s["new"][k]} for k in ("rows", "people", "errors")])
    tab["diff"] = tab["new"] - tab["old"]
    err = pd.DataFrame()
    if old.errors.exists() and new.errors.exists():
        q = "select ERR reason, count(*) n from read_parquet('{}') group by 1"
        err = old_new(con, q.format(old.errors), q.format(new.errors), ["reason"]).sort_values("new", ascending=False)
    body = table(tab) + "<h3>Errors by reason</h3>" + (table(err) if not err.empty else
                                                         "<p class=note>no _errors parquet for both runs (next to them, or --old-errors / --new-errors)</p>")
    return body, {"overview": s}


def concept_name(omop, names: dict) -> str:
    """The concept's name from the harmonisation table, or what the id means when the table has no name for it."""
    if omop in (None, "NA", "unmapped") or pd.isna(omop):
        return "no OMOP id"
    if str(omop) == "0":
        return "not mapped (0)"
    return names.get(str(omop), "(not in the harmonisation table)")


# --- 2. OMOP concepts --------------------------------------------------------------------------------------------------
def omop_counts(con, r: Run) -> pd.DataFrame:
    sums = ", ".join(f"{sql} m{i}" for i, sql in enumerate(MEASURES.values()))
    tot = ", ".join(f"sum(m{i})::bigint m{i}" for i in range(len(MEASURES)))
    df = con.sql(f"""
        with t as (select coalesce(omop, 'unmapped') omop, f, {sums} from {r.label} where f is not null group by all)
        select omop, count(*)::bigint people, {tot} from t group by omop""").df()
    return df.rename(columns={f"m{i}": k for i, k in enumerate(MEASURES)})


def omop_section(con, old: Run, new: Run, out: Path):
    measures = ["people", *MEASURES]
    o, n = omop_counts(con, old), omop_counts(con, new)
    m = o.merge(n, on="omop", how="outer", suffixes=(" old", " new"))
    for k in measures:
        m[[f"{k} old", f"{k} new"]] = m[[f"{k} old", f"{k} new"]].fillna(0).astype("int64")
        m[f"{k} ratio"] = np.where(m[f"{k} old"] > 0, (m[f"{k} new"] / m[f"{k} old"].where(m[f"{k} old"] > 0)).round(3), np.nan)
    try:
        names = {str(k): v for k, v in reference_data.concept_names(None).items()}
    except Exception as e:  # noqa: BLE001 - names are a convenience
        print(f"no concept names: {e}")
        names = {}
    m.insert(1, "concept", m["omop"].map(lambda o: concept_name(o, names)))
    m = m.sort_values("rows new", ascending=False)
    m.to_csv(out / "omop_counts.tsv", sep="\t", index=False)

    appeared = m[(m["rows old"] == 0) & (m["rows new"] > 0)]
    gone = m[(m["rows old"] > 0) & (m["rows new"] == 0)]
    changed = m[(m["rows old"] > 0) & (m["rows new"] > 0)].copy()
    changed["rows diff"] = changed["rows new"] - changed["rows old"]
    changed = changed[changed["rows diff"] != 0].sort_values("rows diff", key=abs, ascending=False)
    cols = ["omop", "concept", "people old", "people new", "rows old", "rows new"]

    # one figure: old vs new per concept, one panel per measure in which some concept changed
    moved = [k for k in measures if (m[f"{k} old"] != m[f"{k} new"]).any()]
    img = "<p class=note>no concept changed in any measure: no figure</p>"
    if moved:
        ncol = min(3, len(moved))
        nrow = -(-len(moved) // ncol)
        fig, axes = plt.subplots(nrow, ncol, figsize=(4.2 * ncol, 3.6 * nrow), squeeze=False)
        for ax, k in zip(axes.flat, moved):
            ov, nv = m[f"{k} old"], m[f"{k} new"]
            diff = ov != nv
            ax.scatter(ov[~diff], nv[~diff], s=8, alpha=0.3, color="grey", label="same")
            ax.scatter(ov[diff], nv[diff], s=22, alpha=0.9, color="tab:orange", label="changed")
            top = max(ov.max(), nv.max(), 1)
            ax.plot([0, top], [0, top], color="red", ls="--", lw=1)
            ax.set_xscale("symlog"), ax.set_yscale("symlog")
            ax.set_xlabel("old", fontsize=8), ax.set_ylabel("new", fontsize=8)
            ax.set_title(f"{k[0].upper()}{k[1:]} per concept", fontsize=10)
            ax.text(0.97, 0.04, f"changed  {int((diff & (ov > 0) & (nv > 0)).sum()):,}\n"
                                f"from 0  {int(((ov == 0) & (nv > 0)).sum()):,}\nto 0  {int(((ov > 0) & (nv == 0)).sum()):,}",
                    transform=ax.transAxes, ha="right", va="bottom", fontsize=8, linespacing=1.4,
                    bbox=dict(boxstyle="round", fc="wheat", alpha=0.5))
            ax.legend(fontsize=7, loc="upper left")
        for ax in list(axes.flat)[len(moved):]:
            ax.set_axis_off()
        fig.suptitle("Old vs new run, one dot per OMOP concept (orange: changed)", fontsize=11)
        fig.tight_layout()
        img = fig_png(fig, out, "omop_counts")

    body = (f"<p>{len(o):,} concepts in the old run, {len(n):,} in the new; {len(appeared):,} appeared, "
            f"{len(gone):,} disappeared, {len(changed):,} changed row counts.</p>" + img
            + "<h3>Appeared</h3>" + table(appeared[cols]) + "<h3>Disappeared</h3>" + table(gone[cols])
            + "<h3>Largest row changes</h3>" + table(changed[cols + ["rows diff"]]))
    return body, {"omop": {"old": len(o), "new": len(n), "appeared": len(appeared), "disappeared": len(gone),
                           "changed_rows": len(changed)}}, names


# --- 3. Mapping --------------------------------------------------------------------------------------------------------
def pairs(con, r: Run):
    con.sql(f"""create or replace temp table p_{r.label} as
        with c as (select coalesce(test, 'NA') test, coalesce(post, 'NA') post, coalesce(unit, 'NA') unit,
                          coalesce(omop, 'NA') omop, coalesce(hu, 'NA') hu, coalesce(cf, 'NA') cf,
                          count(*) n, count(hv) n_hv, count(*) filter (where qc = '0') qc0
                   from {r.label} group by all)
        select test, post, sum(n)::bigint n, sum(n_hv)::bigint n_hv, sum(qc0)::bigint qc0, count(*) combos,
               arg_max(struct_pack(unit := unit, omop := omop, hu := hu, cf := cf), n) m
        from c group by test, post""")


OMOP_CHANGE = """case when o.test is null then 'pair only in new' when n.test is null then 'pair only in old'
     when o.m.omop = n.m.omop then 'same' when o.m.omop = 'NA' then 'gained' when n.m.omop = 'NA' then 'lost'
     when o.m.omop = '0' then 'was 0 (not approved)' when n.m.omop = '0' then 'now 0 (not approved)'
     else 'other concept' end"""


def mapping_section(con, old: Run, new: Run, out: Path, names: dict):
    pairs(con, old), pairs(con, new)
    j = con.sql(f"""
        select coalesce(o.test, n.test) test, coalesce(o.post, n.post) "unit after injection",
               {OMOP_CHANGE} omop_change,
               o.m.omop "omop old", n.m.omop "omop new", o.m.unit "unit old", n.m.unit "unit new",
               o.m.hu "harmonised unit old", n.m.hu "harmonised unit new", o.m.cf "factor old", n.m.cf "factor new",
               coalesce(o.n, 0) "rows old", coalesce(n.n, 0) "rows new",
               coalesce(o.n_hv, 0) "harmonised old", coalesce(n.n_hv, 0) "harmonised new",
               coalesce(o.qc0, 0) "failed QC old", coalesce(n.qc0, 0) "failed QC new"
        from p_{old.label} o full join p_{new.label} n using (test, post)""").df()
    flags = {
        "OMOP concept": j["omop_change"] != "same",
        "cleaned unit": j["unit old"] != j["unit new"],
        "harmonised unit": j["harmonised unit old"] != j["harmonised unit new"],
        "conversion factor": j["factor old"] != j["factor new"],
        "rows": j["rows old"] != j["rows new"],
        "harmonised values": j["harmonised old"] != j["harmonised new"],
        "failed QC": j["failed QC old"] != j["failed QC new"],
    }
    j["changed"] = pd.DataFrame(flags).apply(lambda r: ", ".join(k for k, v in r.items() if v), axis=1)
    rows = np.maximum(j["rows old"], j["rows new"])
    kinds = [{"change": k, "pairs": int(f.sum()), "rows": int(rows[f].sum())} for k, f in flags.items()]
    omop_kinds = (j[j["omop_change"] != "same"].assign(rows=rows).groupby("omop_change")
                  .agg(pairs=("test", "size"), rows=("rows", "sum")).reset_index()
                  .rename(columns={"omop_change": "OMOP change"}).sort_values("rows", ascending=False))
    ch = j[j["changed"] != ""].assign(_r=rows).sort_values("_r", ascending=False).drop(columns="_r")
    for side in ("old", "new"):
        ch.insert(ch.columns.get_loc(f"omop {side}") + 1, f"concept {side}",
                  ch[f"omop {side}"].map(lambda o: concept_name(o, names)))
    ch.to_csv(out / "pairs.tsv", sep="\t", index=False)

    k = pd.DataFrame(kinds)

    shown = ["test", "unit after injection", "changed", "omop old", "concept old", "omop new", "concept new",
             "unit old", "unit new", "harmonised unit old", "harmonised unit new", "factor old", "factor new",
             "rows old", "rows new", "failed QC old", "failed QC new"]
    body = (f"<p>{len(j):,} test x unit pairs; {len(ch):,} changed. Each pair is described by its most common mapping."
            "</p><h3>Changes by kind</h3>" + table(k, None) + "<h3>OMOP changes</h3>" + table(omop_kinds, None)
            + "<h3>Changed pairs (most rows first)</h3>" + table(ch[shown]))
    return body, {"mapping": {"pairs": len(j), "changed": len(ch), "by_kind": kinds}}, j


# --- 4. Reference limits -----------------------------------------------------------------------------------------------
def reference_section(con, old: Run, new: Run, out: Path):
    num = lambda c: f"try_cast(replace({c}, ',', '.') as double)"
    kind = ("case when lo is not null and hi is not null then 'low and high' when lo is not null then 'low only' "
            "when hi is not null then 'high only' else 'none' end")
    q = f"select coalesce(ref_src, 'NA') limit_source, {kind} limits, count(*) n from {{}} group by all"
    src = old_new(con, q.format(old.label), q.format(new.label), ["limit_source", "limits"])
    src = src.sort_values(["limit_source", "limits"]).reset_index(drop=True)
    q = (f"select coalesce(test, 'NA') test, coalesce(ref_src, 'NA') limit_source, {kind} limits, count(*) n "
         "from {} where lo is not null or hi is not null group by all")
    tests = old_new(con, q.format(old.label), q.format(new.label), ["test", "limit_source", "limits"])
    tests = tests[tests["diff"] != 0].sort_values("diff", key=abs, ascending=False)
    q = f"select count(*) from {{}} where {num('hi')} = 0 and {num('lo')} > 0"
    zero = {"old": con.sql(q.format(old.label)).fetchone()[0], "new": con.sql(q.format(new.label)).fetchone()[0]}

    img = "<p class=note>no test's limit rows changed: no figure</p>"
    t = tests.head(15)[::-1]
    if not t.empty:
        fig, ax = plt.subplots(figsize=(9, 0.9 + 0.32 * len(t)))
        ax.barh([f"{a} ({b}, {c})" for a, b, c in zip(t["test"], t["limit_source"], t["limits"])], t["diff"],
                color=np.where(t["diff"] > 0, "tab:blue", "tab:red"))
        ax.axvline(0, color="black", lw=0.8)
        ax.tick_params(axis="y", labelsize=8)
        ax.set_xlabel("rows, new - old")
        ax.set_title(f"tests whose limit rows changed most (top {len(t)})", fontsize=10)
        fig.tight_layout()
        img = fig_png(fig, out, "reference_limits")

    body = (f"<p>High limit 0 under a positive low limit: {zero['old']:,} rows old, {zero['new']:,} new.</p>" + img
            + "<h3>Rows by limit source and kind</h3>" + table(src, None)
            + "<h3>Tests whose limit rows changed</h3>" + table(tests))
    return body, {"reference": {"zero_high": zero, "by_source": src.to_dict("records")}}


# --- 5. Verdict --------------------------------------------------------------------------------------------------------
FIELDS = ["rows", "unit_post_inj", "unit", "omop", "harmonised_unit", "harmonised_value", "factor", "qc",
          "imputed_outcome"]


def changed_rows(con, old: Run, new: Run) -> tuple[dict, int]:
    """Rows mode: the two runs joined on ROWID; per field, the rows whose value differs, as SQL over table k."""
    con.sql(f"""create or replace temp table k as select o.test,
          o.post post_old, n.post post_new, o.unit unit_old, n.unit unit_new, o.omop omop_old, n.omop omop_new,
          o.hu hu_old, n.hu hu_new, o.cf cf_old, n.cf cf_new, try_cast(o.hv as double) hv_old,
          try_cast(n.hv as double) hv_new, o.qc qc_old, n.qc qc_new, o.imp imp_old, n.imp imp_new
        from {old.label} o join {new.label} n using (row_id)""")
    joined = con.sql("select count(*) from k").fetchone()[0]
    hv = ("(hv_old is null) <> (hv_new is null) or abs(hv_old - hv_new) > "
          "1e-6 * greatest(abs(hv_old), abs(hv_new), 1e-12)")
    return {"unit_post_inj": "post_old is distinct from post_new", "unit": "unit_old is distinct from unit_new",
            "omop": "omop_old is distinct from omop_new", "harmonised_unit": "hu_old is distinct from hu_new",
            "harmonised_value": hv, "factor": "cf_old is distinct from cf_new",
            "qc": "qc_old is distinct from qc_new", "imputed_outcome": "imp_old is distinct from imp_new"}, joined


def verdict_section(con, old: Run, new: Run, pairs_table: pd.DataFrame | None, args):
    """Per field, the rows and tests that changed; with --expect / --expect-tests, the changes outside the plan."""
    n_old, n_new = (con.sql(f"select count(*) from {r.label}").fetchone()[0] for r in (old, new))
    mode = args.mode if args.mode != "auto" else ("pairs" if max(n_old, n_new) > args.rows_limit else "rows")
    if pairs_table is None or (mode == "rows" and not (old.has(["row_id"]) and new.has(["row_id"]))):
        if args.expect is not None or args.expect_tests is not None:
            raise SystemExit("--expect needs the engine main outputs of both runs (with ROWID and the mapping columns)")
        return "<p class=note>No verdict: pass the engine main outputs.</p>", {
            "verdict": {"mode": None, "changed": {}, "unexpected": {}, "status": "not checked"}}
    changes = {}
    if mode == "rows":
        cond, joined = changed_rows(con, old, new)
        for field, where in cond.items():
            t = con.sql(f"select coalesce(test, 'NA') test, count(*) n from k where {where} "
                        "group by 1 order by 2 desc, 1").df()
            if len(t):
                changes[field] = {"rows": int(t.n.sum()), "tests": t.test.tolist()}
        if n_old != joined or n_new != joined:  # rows in one run only: no test to name
            changes["rows"] = {"rows": int(n_old - joined + n_new - joined), "tests": []}
    else:
        j = pairs_table
        o, n = j["rows old"], j["rows new"]
        both = (o > 0) & (n > 0)
        h_o, h_n = j["harmonised old"] == 0, j["harmonised new"] == 0
        cond = {"rows": o != n, "unit_post_inj": ~both,
                "unit": both & (j["unit old"] != j["unit new"]),
                "omop": both & (j["omop old"] != j["omop new"]),
                "harmonised_unit": both & (j["harmonised unit old"] != j["harmonised unit new"]),
                # gained or lost its harmonised values, or kept them with another factor
                "harmonised_value": both & ~(h_o & h_n) & (h_o | h_n | (j["factor old"] != j["factor new"])),
                "factor": both & (j["factor old"] != j["factor new"]),
                "qc": j["failed QC old"] != j["failed QC new"]}
        rows = np.maximum(o, n)
        for field, m in cond.items():
            if m.any():
                t = pd.DataFrame({"test": j.loc[m, "test"], "n": rows[m]}).groupby("test")["n"].sum()
                t = t.sort_values(ascending=False, kind="stable")
                changes[field] = {"rows": int(t.sum()), "tests": t.index.tolist()}
    unexpected = {}
    for field, ch in changes.items():
        if args.expect is not None and field not in args.expect:
            unexpected[field] = {"rows": ch["rows"], "tests": ch["tests"][:50], "why": "field not expected"}
        elif args.expect_tests is not None:
            other = [x for x in ch["tests"] if x not in args.expect_tests]
            if other or (field == "rows" and not ch["tests"]):
                unexpected[field] = {"tests": other[:50],
                                     "why": "tests not expected" if other else "rows in one run only"}
    checked = args.expect is not None or args.expect_tests is not None
    v = {"mode": mode, "rows_old": int(n_old), "rows_new": int(n_new),
         "changed": {f: {"rows": c["rows"], "n_tests": len(c["tests"]), "tests": c["tests"][:50]}
                     for f, c in changes.items()},
         "expect": args.expect, "expect_tests": args.expect_tests, "unexpected": unexpected,
         "status": ("unexpected" if unexpected else "ok") if checked else "not checked"}
    k = pd.DataFrame([{"field": f, "rows": c["rows"], "tests": c["n_tests"],
                       "first tests": ", ".join(c["tests"][:5]), "unexpected": f in unexpected}
                      for f, c in v["changed"].items()])
    body = (f"<p>{mode} mode; status: <b>{v['status']}</b>"
            + (f" (expected fields: {', '.join(args.expect) or 'none'})" if args.expect is not None else "") + "</p>"
            + (table(k, None) if len(k) else "<p>No changes.</p>"))
    return body, {"verdict": v}


# --- Report ------------------------------------------------------------------------------------------------------------
CSS = """body{font-family:system-ui,sans-serif;margin:2em auto;max-width:1300px;color:#222}
h1{font-size:1.5em} h2{border-bottom:2px solid #ddd;padding-bottom:.2em;margin-top:2em} h3{font-size:1.05em}
table{border-collapse:collapse;font-size:12px;margin:.5em 0} th,td{padding:3px 8px;border-bottom:1px solid #eee;
text-align:left} th{background:#f5f5f5} td{white-space:nowrap} img{max-width:100%;margin:.5em 0}
.note{color:#777;font-size:12px} .warn{background:#fff4e0;padding:.5em 1em;border-left:4px solid #f0a020}
nav a{margin-right:1em}"""


def main(argv=None):
    args = parse_args(argv)
    log = elapsed_log()
    args.out.mkdir(parents=True, exist_ok=True)
    tmp = args.out / "tmp"
    con = duckdb_connect(args.memory_limit, args.threads, tmp)
    old = Run(con, args.old, "run_old", args.test, args.old_errors)
    new = Run(con, args.new, "run_new", args.test, args.new_errors)
    log(f"old {args.old}\nnew {args.new}")

    sections, summary = [], {"old": str(args.old), "new": str(args.new), "test": args.test}
    pairs_table = None
    body, s = overview(con, old, new)
    sections.append(("overview", "Overview", body)), summary.update(s), log("overview")
    body, s, names = omop_section(con, old, new, args.out)
    sections.append(("omop", "OMOP concepts: what changed", body)), summary.update(s), log("OMOP concepts")
    for key, title, fn in (("mapping", "Mapping: why it changed", lambda: mapping_section(con, old, new, args.out, names)),
                           ("reference", "Reference limits", lambda: reference_section(con, old, new, args.out))):
        missing = [k for k in NEEDS[key] if not (old.has([k]) and new.has([k]))]
        if missing:
            body = (f"<p class=warn>Left out: {', '.join(COLS[k] for k in missing)} is not in both inputs "
                    "(a _RELEASE parquet doesn't have it): pass the engine main outputs.</p>")
        else:
            body, s, *rest = fn()
            summary.update(s)
            if key == "mapping":
                pairs_table = rest[0]
        sections.append((key, title, body)), log(title)

    body, s = verdict_section(con, old, new, pairs_table, args)
    sections.append(("verdict", "Verdict", body)), summary.update(s), log("verdict")

    when = time.strftime("%Y-%m-%d %H:%M")
    nav = "".join(f'<a href="#{k}">{html.escape(t)}</a>' for k, t, _ in sections)
    doc = (f"<!DOCTYPE html><html><head><meta charset=utf-8><title>Release diff</title><style>{CSS}</style></head><body>"
           f"<h1>Release diff</h1><p>old: <code>{html.escape(str(args.old))}</code><br>new: "
           f"<code>{html.escape(str(args.new))}</code><br>made {when}{' (--test sample)' if args.test else ''}</p>"
           "<p class=warn>Counts per concept and test, some of few people: keep this report in the secure "
           f"environment.</p><nav>{nav}</nav>"
           + "".join(f'<h2 id="{k}">{html.escape(t)}</h2>{b}' for k, t, b in sections) + "</body></html>")
    page = args.out / f"{args.prefix}_release_diff.html"
    page.write_text(doc, encoding="utf-8")
    (args.out / "summary.json").write_text(json.dumps(summary, indent=1, default=int), encoding="utf-8")
    shutil.rmtree(tmp, ignore_errors=True)
    log(f"wrote {page}")
    v = summary["verdict"]
    for field in FIELDS:
        if field in v["changed"]:
            mark = "  UNEXPECTED" if field in v["unexpected"] else ""
            print(f"  {field}: {v['changed'][field]['rows']:,} rows, {v['changed'][field]['n_tests']:,} tests{mark}")
    print(f"verdict ({v['mode']} mode): " + ("no changes; " if not v["changed"] else "") + v["status"])
    return 1 if v["unexpected"] else 0


if __name__ == "__main__":
    raise SystemExit(main())

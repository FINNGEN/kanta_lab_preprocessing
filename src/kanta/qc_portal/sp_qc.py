#!/usr/bin/env python3
"""
sp_qc.py

Service-provider (SP) and time QC for OMOP concepts: which labs, and when, deviate from the national picture, and why.

0 rows       each OMOP's rows from the engine output (--input, default the latest run in $KANTA_DATA_ROOT/engine),
             cached under --cache/rows_<input name>/omop=<id>/: one row per result with a value (SP, test, unit, QC
             note, hashed person, year, month, sex, age, harmonized and raw value, the unit before injection,
             extracted, decimals, QC pass, TEST_OUTCOME, numeric reference limits, range source). The OMOPs not cached
             yet are extracted together, in one pass over the input (duckdb, a partitioned write: no sort); the cache
             is dropped when the input file changes (size or mtime) or with --force-rows. Units and harmonization are
             audit.py's job; here they only show up as cause hints.

Per OMOP (cached under --cache/omop=<id>/, rebuilt when its rows change or the parameters do):
  1 baseline   per sex x 10-year age band: median and Tukey fences (--fence-k) of log10 harmonized value, and the share
               of rows outside them; per sex x minor/adult: the typical (modal) reference limits, converted with each
               row's own factor (harmonized / raw value) so that all SPs share one scale
  2 counts     per SP x year x month: rows, a histogram of residuals (log10 value minus its stratum median, i.e. a shift
               adjusted for sex and age), observed and expected outliers, QC fails, TEST_OUTCOME against the row's own
               range, jumps from the person's own mean (leave-one-out, Tukey fences on the national jumps), converted
               limits per sex x minor/adult, and the mix of test, unit, unit missing, extracted, decimals, QC note,
               range source and outcome (for the causes)
  3 flags      (thresholds below; the year flags of one SP and kind are merged when consecutive)
     shift         median >= x--shift off national, per SP x year
     step          the best single breakpoint in an SP's monthly medians (>= --min-seg months each side, >= x--step,
                   >= --step-z noise units); "with range change" when its upper limit changed at the same time
                   (a method change, e.g. creatinine), "range unchanged" otherwise (drift or a data problem)
     episode       >= --episode-months consecutive months off the SP's own baseline (median >= x--shift and >=
                   --episode-z noise units, or outliers O/E >= --oe) that return to it afterwards (e.g. HDL, one place
                   for about a year)
     outliers      outliers outside the stratum fences, O/E >= --oe and >= --min-events, per SP x year
     qc_fail       QC-fail rate >= --oe x national and >= --min-events, per SP x year
     range         the SP's typical upper (or lower) limit >= x--range-margin off national, per sex, adults only
                   (children's limits change with age within "minor")
                   (e.g. ferritin HUSLAB, TPO-Ab assays)
     range_change  an SP's typical upper limit changed >= x--range-step between consecutive years
     outcome       TEST_OUTCOME disagrees with the row's own range (H/L vs N) in >= --outcome-rate of rows, >= --oe x
                   national, per SP x year
     outcome_shift an SP's share of values with a TEST_OUTCOME changes by >= --oc-step between consecutive years (it
                   started or stopped sending outcomes, often only N); raw run only
     person_jump   values far from the same person's other values, O/E >= --oe and >= --min-events, per SP x year
  4 cause      per flag with an SP and a period: the category whose share changed most in the flagged period vs the
               SP's other periods (vs the other SPs when the SP has no other period), e.g. "decimals 1: 3% -> 96%"

Usage
-----
  python3 sp_qc.py [--omop ID ...] [--input PARQUET] [--out DIR] [--cache DIR] [--scale all|raw|uln|lln]

--scale all (default): raw values and multiples of ULN and of LLN; TSVs per run (_uln, _lln for the scaled ones).
--scale uln / lln: every value as a multiple of its own row's upper / lower reference limit (raw value over raw limit),
so labs on different assays compare; rows without that limit are left out; outputs and caches get _uln / _lln.

--omop defaults to the QC-thread concepts (creatinine, ALT, ferritin, HDL, TPO-Ab, TSH, holo-TC, CRP, sodium); --all runs
every OMOP in the input with >= --min-rows rows, every row counted (with a value or not, as audit.py; then
extracted --extract-batch OMOPs per pass over the input; one run at a time per cache, a lock file guards it). Writes
TSVs only (the portal draws the figures) into --out:
  sp_qc_<omop>_flags.tsv       that OMOP's flags
  sp_qc_<omop>_sp_year.tsv     per SP x year: rows with a value, shift, % above ULN / below LLN, outliers O/E, QC fail %,
                               outcome mismatch %, % with an outcome (TEST_OUTCOME, any code), % with an abnormal
                               one (H / L / A, HH / LL / AA merged in), person-jump O/E, typical upper limit
  sp_qc_<omop>_ranges.tsv      per limit x sex x minor/adult x SP: rows, the SP's typical limit and its share, national
  sp_qc_<omop>_timing.tsv      per SP and for all labs: % of rows per hour of the day and per weekday; for all labs the
                               median value per hour / weekday vs all (same sex x age)
  sp_qc_<omop>_locations.tsv   for all labs (overall, per year), per SP (its shown years) and per SP x year: % of every
                               row with a number, an outcome text, pos / neg, nothing; % positive; an SP's 3 main texts;
                               per SP and all labs the % of rows per TEST_OUTCOME class (pct_H ... pct_NA).
                               Shares only. From outcomes_sp_year.parquet (one pass over the input, every row)
Flags from where the results are: location_shift (an SP's share of rows with a number changes by >= --loc-step between
two consecutive years: a reporting change, also given as the likely cause of a value flag of that SP around then) and
pos_rate (an SP's % positive >= --pos-x off national in years with >= --min-cell pos / neg rows).
SERVICE_PROVIDER is a pseudonym in R15: SPs are labelled by the organisation most of their rows' coding systems belong to
(CODING_SYSTEM_MAP), plus the end of the pseudonym.

Privacy (a hard condition): every published number covers >= --min-n (5) people, not just rows.
  - Each cached aggregate row carries a people sketch: the 5 smallest distinct person hashes of its rows. Sketches of
    months, years, periods or labs merge exactly for the ">= 5 people" test, so no gate goes back to the rows.
  - A lab-year is shown when its rows with a value cover >= 5 people; otherwise BELOW_THRESHOLD, and it is left out of
    every total over years (lab totals, range groups, flags), so a hidden year is never a difference of shown numbers.
  - A share k / n (and an O/E, a % above ULN, a cause) is shown only when the part and the rest are each nobody or
    >= 5 people. All count shares use the rows with a value as their base, so no two shown totals differ by a group.
  - Count flags (outliers, jumps, QC fails, outcome) need the events themselves to cover >= 5 people: a burst from a
    few people is not flagged. Steps and episodes need >= 5 people on each side, and their rows are hidden when the
    rest of the years they touch is a small group. Range groups of a lab, and the hours / weekdays of a lab, get
    secondary suppression (hidden cells together >= 5 people). A x ULN / x LLN lab-year is hidden when the rows the
    scaled run leaves out (no limit) are a small group. Published quantiles stay where >= 5 people lie beyond them.
  - Before writing, each TSV is checked once more for counts of 1..4 rows (also "k of n values" in the text, both k
    and n - k); if one is found nothing is written. The cache holds hashed person ids: it stays in --cache.
"""
import argparse
import copy
import json
import math
import os
import time
import traceback
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from kanta import privacy
from kanta.privacy import (
    BELOW, MIN_N, SKETCH, _explode, cross_suppress, has_ids, merge_sketch, pset, pub, publish_tsv, share_cells, share_ok, sig_round, sketch_sql, suppress_group,
)
from kanta.qc_portal.common import (
    BIN, ENGINE_DIR, LOC_CLASSES, OC_CLASSES, ORG_MAP, STAGES, _T_START, add_run_dir_arg, done_marker, end_profile, ensure_rows, group_mode_p, harmonisation_table, load_labels, loc_class, location_data, log, mark_done, outcome_counts, part_mtime, resolve_run_dir, spill_dir, sql_str, start_profile, up_to_date, wq_hist,
)


from kanta.runs import RAM_GB, latest_engine_output

THREAD = ["3020564", "3006923", "3001122", "3023602", "3027238", "3009201", "43054903", "3020460", "3019550"]
RCLIP = 2.0  # residuals clipped to +- this (log10) before binning
MAX_GAP = 2  # missing months allowed inside a run of an SP's monthly series
CACHE_VERSION = "v11"  # v11: harmonized limits rounded to 6 significant digits (were 6 decimals: tiny ones became 0); v10: + rows with an outcome / an abnormal outcome (n_ocf, n_oca)
# an upper limit of 999, 9999, 99999, ...: "no upper limit" (some labs send it for one-sided ranges, e.g. HDL)
SENTINEL = "({x} >= 999 and abs({x} + 1 - power(10, round(log10({x} + 1)))) < 1e-6)"
DIMS = {  # cause dimension -> SQL expression (as text)
    "test": "cast(k_test as varchar)", "unit": "cast(k_unit as varchar)", "note": "cast(k_note as varchar)",
    "unit_missing": "cast(unit_missing as varchar)", "extracted": "cast(extracted as varchar)",
    "decimals": "cast(decimals as varchar)", "ref_src": "cast(ref_src as varchar)",
    "time": ("case when hm is null then 'no time' when hm = 0 then '00:00' when hm < 360 then 'night 0-6' "
             "when hm < 1080 then 'day 6-18' else 'evening 18-24' end"),
}
DIM_LABEL = {"test": "test name", "unit": "unit", "note": "QC note", "unit_missing": "unit missing before injection",
             "extracted": "value extracted from text", "decimals": "decimals", "ref_src": "range source", "time": "time of day"}
KINDS = ["step", "episode", "shift", "range", "outliers", "person_jump", "qc_fail", "outcome", "range_change",
         "location_shift", "pos_rate", "outcome_shift"]



STAGES.add("imports", time.perf_counter() - _T_START)


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def group_median(df, keys, val, w="n"):
    """Median of the integer bin `val` per `keys`, interpolated within its bin (the grouped-data median), so that
    medians move smoothly instead of snapping to bin centres. In bin units."""
    if df.empty:
        return pd.DataFrame(columns=keys + ["med", "rows"])
    # one row per bin first: the interpolation needs the bin's whole count (rows of several months share a bin)
    d = df.groupby(keys + [val], as_index=False)[w].sum().sort_values(keys + [val])
    d = d.assign(cum=d.groupby(keys)[w].cumsum(), tot=d.groupby(keys)[w].transform("sum"))
    m = d[d["cum"] >= d["tot"] / 2].groupby(keys, as_index=False).first()
    m["med"] = m[val] - 0.5 + (m["tot"] / 2 - (m["cum"] - m[w])) / m[w]
    return m[keys + ["med", "tot"]].rename(columns={"tot": "rows"})


def fx(log_ratio):
    """A log10 ratio as a factor: 0.1 -> 'x1.26', -0.1 -> '/1.26'."""
    if log_ratio is None or not np.isfinite(log_ratio):
        return ""
    y = 10 ** abs(log_ratio)
    return ("x" if log_ratio >= 0 else "/") + (f"{y:.2f}" if y < 10 else f"{y:.0f}")


def fnum(x):
    if x is None or not np.isfinite(x):
        return ""
    return f"{x:.0f}" if abs(x) >= 1000 else f"{x:.3g}"


def ym(t):
    """Month index (year * 12 + month - 1) -> 'YYYY-MM'."""
    return f"{int(t) // 12}-{int(t) % 12 + 1:02d}"


def main_limit(r):
    """The limit an SP's range is followed by: its upper limit, or the lower one when it has no upper (e.g. HDL), in
    its main sex x minor/adult group (adults when there are any: children's limits change with age within "minor").
    Returns (rows of that group with that limit, column, 'upper'/'lower', label)."""
    col, name = ("lhi", "upper") if r["lhi"].notna().any() else ("llo", "lower")
    r = r[r[col].notna()]
    if (r["ag"] == "adult").any():
        r = r[r["ag"] == "adult"]
    main = r.groupby(["sx", "ag"])["n"].sum().idxmax()
    return r[(r["sx"] == main[0]) & (r["ag"] == main[1])], col, name, f"{sex_label(main[0])} {main[1]}"


def sex_label(s):
    return {"0": "F", "1": "M"}.get(str(s), "U")


# ---------------------------------------------------------------------------
# Labels
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# 0 Rows per OMOP (duckdb, from the engine output, cached until it changes)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# 1-2 Build (duckdb, cached per OMOP)
# ---------------------------------------------------------------------------

TABLES = ["strata", "jump", "cells", "res", "rng", "dims", "orgs", "vals", "tod", "todres"]
# cells: event kind -> SQL condition over x (rj + observed / expected outcome). Every published count share has the
# rows with a value as its base (one denominator everywhere, so that no two shown totals differ by a small group), and
# needs both the kind and its complement within that base (the next one) to be empty or >= MIN_N people. xhi / xlo:
# the rows with a value but without an upper / lower limit, the remainder between a run and its x ULN / x LLN run.
CELL_KINDS = {
    "v": "lv is not null",
    "out": "lv < flo or lv > fhi", "in": "lv >= flo and lv <= fhi",
    "jump": "jr < $jlo or jr > $jhi", "nojump": "lv is not null and not coalesce(jr < $jlo or jr > $jhi, false)",
    "qcf": "lv is not null and qc_pass = 0", "qcp": "lv is not null and coalesce(qc_pass <> 0, true)",
    "ocm": "lv is not null and oc_mis", "ocok": "lv is not null and not oc_mis",
    # TEST_OUTCOME sent at all (any code), and abnormal (H / L / A, HH / LL / AA merged in)
    "ocf": "lv is not null and outcome is not null", "ocnf": "lv is not null and outcome is null",
    "oca": "lv is not null and oo in ('H', 'L', 'A')", "ocna": "lv is not null and coalesce(oo not in ('H', 'L', 'A'), true)",
    "above": "lv is not null and v > hi_h", "nabove": "lv is not null and hi_h is not null and v <= hi_h",
    "below": "lv is not null and v < lo_h", "nbelow": "lv is not null and lo_h is not null and v >= lo_h",
    "xhi": "lv is not null and hi_h is null", "xlo": "lv is not null and lo_h is null",
}
# hour of the day: SQL over hm (minute of the day, null without a time; exactly 00:00 on its own)
HOUR_CAT = "case when hm is null then 'none' when hm = 0 then '00:00' else lpad(cast(hm // 60 as varchar), 2, '0') end"


SUBSET_LIMIT = {"uln": "hi_h", "lln": "lo_h"}  # a scaled run keeps the rows with its limit > 0 (see build)
SUBSETS = {s: f"{c} > 0" for s, c in SUBSET_LIMIT.items()}
_SHARED = {}  # (omop, rows folder, its mtime) -> {scale: tables}: what the raw build computed for the scaled runs


def sketch_sql_sub(keys, src, where="true"):
    """sketch_sql over all of `src` and, in the same pass, over each SUBSETS's rows (columns n_<scale>, p_<scale>)."""
    k = ", ".join(keys)
    n_sub = "".join(f", count(*) filter (where {c}) n_{s}" for s, c in SUBSETS.items())
    out_sub = "".join(f", sum(n_{s})::bigint n_{s}, min(f, {SKETCH}) filter (where f is not null and n_{s} > 0) p_{s}"
                      for s in SUBSETS)
    return f"""with d as (select {k}, f, count(*) n{n_sub} from {src} where {where} group by all)
               select {k}, sum(n)::bigint n, min(f, {SKETCH}) filter (where f is not null) p{out_sub} from d group by all"""


def split_sub(df, cols):
    """{"raw": df[cols], scale: its rows (n_<scale> > 0) with n (and p) taken from n_<scale> (p_<scale>)} of a table
    with per-subset columns (sketch_sql_sub, or counts n_<scale>)."""
    out = {"raw": df[cols].reset_index(drop=True)}
    for s in SUBSETS:
        d = df[df[f"n_{s}"] > 0]
        d = d.assign(**{c: d[f"{c}_{s}"] for c in ("n", "p") if c in cols})
        out[s] = d[cols].reset_index(drop=True)
    return out


def build(omop, args, con, rows):
    part = rows / f"omop={omop}"
    if not part.is_dir():
        log(f"OMOP {omop}: no rows in {Path(args.input).name}, skipped")
        return None
    cdir = args.cache / f"omop={omop}{scale_sfx(args)}"
    meta_p = cdir / "meta.json"
    params = {"version": CACHE_VERSION, "fence_k": args.fence_k, "bin": BIN, "min_stratum": args.min_stratum,
              "scale": args.scale}
    src_mtime = part_mtime(part)
    if meta_p.exists() and not args.force:
        meta = json.loads(meta_p.read_text())
        fresh = meta.get("params") == params and meta.get("base") == str(part) and meta.get("base_mtime", 0) >= src_mtime
        if fresh and meta.get("empty"):  # nothing to analyse last time either (e.g. no lower limits for x LLN)
            log(f"OMOP {omop}: cached, no rows{'' if args.scale == 'raw' else ' with that limit'} ({cdir})")
            return None
        if fresh and all((cdir / f"{t}.parquet").exists() for t in TABLES):
            log(f"OMOP {omop}: cached ({cdir})")
            return {t: pd.read_parquet(cdir / f"{t}.parquet") for t in TABLES} | {"meta": meta}

    P = f"read_parquet({sql_str(str(part) + '/*.parquet')})"
    log(f"OMOP {omop}: aggregating {part} ...")
    con.sql(f"""create or replace temp view r0 as
        select sp k_sp, test k_test, f, year, month, coalesce(cast(sex as varchar), 'U') sx,
               case when age is null then -1 when age >= 90 then 90 else (floor(age / 10) * 10)::int end band,
               case when age is null then 'U' when age < 18 then 'minor' else 'adult' end ag,
               v, v_raw, case when v > 0 then log10(v) end lv,
               case when v > 0 and v_raw > 0 and ref_high > 0 and not {SENTINEL.format(x="ref_high")}
                    then {sig_round("ref_high * v / v_raw")} end hi_h,
               case when v > 0 and v_raw > 0 and ref_low > 0 then {sig_round("ref_low * v / v_raw")} end lo_h,
               ref_low, ref_high, qc_pass, outcome, unit k_unit, note k_note, unit_missing, extracted, decimals, ref_src,
               org, h_unit, hm, dow
        from {P}""")
    # --scale uln / lln: every value as a multiple of its own row's upper / lower limit (the same as raw value over raw
    # limit, so independent of the unit conversion); rows without that limit left out
    lim = {"uln": "hi_h", "lln": "lo_h"}.get(args.scale)
    con.sql("create or replace temp view r as " + (
        "select * from r0" if lim is None else
        f"select * replace (case when v > 0 then log10(v / {lim}) end as lv) from r0 where {lim} > 0"))

    # --- 1 baseline per sex x age band (small strata take the pooled values)
    h = con.sql(f"select sx, band, round(lv / {BIN})::int b, count(*) n from r where lv is not null group by all").df()
    if h.empty:
        cdir.mkdir(parents=True, exist_ok=True)
        meta_p.write_text(json.dumps({"omop": omop, "params": params, "base_mtime": src_mtime, "base": str(part),
                                      "empty": True, "created": time.strftime("%Y-%m-%dT%H:%M:%S")}, indent=1) + "\n")
        log(f"OMOP {omop}: " + (f"no rows with a {'lower' if args.scale == 'lln' else 'upper'} reference limit > 0, "
                                f"x {args.scale.upper()} skipped" if lim else "no harmonized values > 0, skipped"))
        return None

    def stratum(d):
        b = d["b"].to_numpy() * BIN
        p25, p50, p75 = (wq_hist(b, d["n"], q) for q in (0.25, 0.5, 0.75))
        iqr = max(p75 - p25, 2 * BIN)
        flo, fhi = p25 - args.fence_k * iqr, p75 + args.fence_k * iqr
        n = d["n"].sum()
        out = d.loc[(b < flo) | (b > fhi), "n"].sum()
        return pd.Series({"med": p50, "flo": flo, "fhi": fhi, "p_out": out / n, "rows": n})

    pooled = stratum(h)
    st = h.groupby(["sx", "band"]).apply(stratum, include_groups=False).reset_index()
    small_st = st["rows"] < args.min_stratum
    st.loc[small_st, ["med", "flo", "fhi", "p_out"]] = pooled[["med", "flo", "fhi", "p_out"]].to_numpy()
    st["pooled"] = small_st
    con.register("st_df", st)
    con.sql("create or replace temp table st as select * from st_df")

    # --- persons: mean log10 value over the person's rows inside the stratum fences (so one gross error doesn't move
    # it), leaving the row itself out; national fences of the jumps
    con.sql("""create or replace temp table pers as
               select f, count(*) pn, sum(lv) ps from r join st using (sx, band)
               where lv between flo and fhi and f is not null group by f""")
    con.sql("""create or replace temp view rj as
               select x.*, case when x.lv is not null and x.n_oth >= 2
                                then x.lv - (x.ps - case when x.inside then x.lv else 0 end) / x.n_oth end jr
               from (select r.*, st.p_out, st.flo, st.fhi, st.med, coalesce(r.lv between st.flo and st.fhi, false) inside,
                            p.ps, coalesce(p.pn, 0) - case when coalesce(r.lv between st.flo and st.fhi, false) then 1
                                                           else 0 end n_oth
                     from r join st using (sx, band) left join pers p using (f)) x""")
    jh = con.sql(f"""select round(greatest(least(jr, {RCLIP}), -{RCLIP}) / {BIN})::int b, count(*) n
                     from rj where jr is not null group by all""").df()
    if len(jh):
        b = jh["b"].to_numpy() * BIN
        q1, q3 = wq_hist(b, jh["n"], 0.25), wq_hist(b, jh["n"], 0.75)
        iqr = max(q3 - q1, 2 * BIN)
        jlo, jhi = q1 - args.fence_k * iqr, q3 + args.fence_k * iqr
        p_jump = jh.loc[(b < jlo) | (b > jhi), "n"].sum() / jh["n"].sum()
    else:
        jlo, jhi, p_jump = -RCLIP, RCLIP, 0.0
    jump = pd.DataFrame([{"jlo": jlo, "jhi": jhi, "p_jump": p_jump}])

    # --- 2 counts per SP x year x month, and a people sketch per kind of row
    oc_obs = ("case when upper(outcome) in ('H', 'HH') then 'H' when upper(outcome) in ('L', 'LL') then 'L' "
              "when upper(outcome) = 'N' then 'N' when upper(outcome) in ('A', 'AA') then 'A' end")
    oc_exp = ("case when v_raw is null then null when ref_high is not null and v_raw > ref_high then 'H' "
              "when ref_low is not null and v_raw < ref_low then 'L' "
              "when ref_high is not null or ref_low is not null then 'N' end")
    con.sql(f"""create or replace temp view x as
        select *, coalesce((oo = 'N' and oe in ('H', 'L')) or (oo in ('H', 'L', 'A') and oe = 'N')
                           or (oo = 'H' and oe = 'L') or (oo = 'L' and oe = 'H'), false) oc_mis
        from (select rj.*, {oc_obs} oo, {oc_exp} oe from rj)""")
    cells = con.sql(f"""
        select k_sp, year, month, count(*) n, count(lv) n_v,
               sum(case when lv is not null then p_out end) exp_out,
               count(*) filter (where lv < flo or lv > fhi) obs_out,
               count(*) filter (where lv is not null and qc_pass is not null) n_qc,
               count(*) filter (where lv is not null and qc_pass = 0) qc_fail,
               count(jr) n_j, count(*) filter (where jr < {jlo} or jr > {jhi}) obs_jump,
               count(*) filter (where lv is not null and oo is not null and oe is not null) n_oc,
               count(*) filter (where lv is not null and oo = 'N' and oe in ('H', 'L')) oc_said_normal,
               count(*) filter (where lv is not null and oo in ('H', 'L', 'A') and oe = 'N') oc_said_abnormal,
               count(*) filter (where lv is not null and ((oo = 'H' and oe = 'L') or (oo = 'L' and oe = 'H'))) oc_flipped,
               count(*) filter (where lv is not null and outcome is not null) n_ocf,
               count(*) filter (where lv is not null and oo in ('H', 'L', 'A')) n_oca,
               count(*) filter (where ref_low is not null or ref_high is not null) n_ref,
               count(*) filter (where lv is not null and hi_h is not null) n_hi,
               count(*) filter (where lv is not null and v > hi_h) above,
               count(*) filter (where lv is not null and lo_h is not null) n_lo,
               count(*) filter (where lv is not null and v < lo_h) below
        from x group by all""").df()
    kinds = {k: c.replace("$jlo", repr(float(jlo))).replace("$jhi", repr(float(jhi))) for k, c in CELL_KINDS.items()}
    sk = con.sql(f"""
        with pm as (select k_sp, year, month, f, {', '.join(f'bool_or({c}) "{k}"' for k, c in kinds.items())}
                    from x where f is not null group by all)
        select k_sp, year, month, {', '.join(f'min(f, {SKETCH}) filter (where "{k}") "p_{k}"' for k in kinds)}
        from pm group by all""").df()
    cells = cells.merge(sk, on=["k_sp", "year", "month"], how="left")
    res = con.sql(f"""
        select k_sp, year, month, round(greatest(least(lv - st.med, {RCLIP}), -{RCLIP}) / {BIN})::smallint rb, count(*) n
        from r join st using (sx, band) where lv is not null group by all""").df()
    # the dimensions, the labs' organisations and the ranges depend on which rows a run keeps, not on its scale: the
    # raw build computes them for the scaled runs too, in the same passes (each scaled run's rows: SUBSETS; the ranges
    # are per limit, so a scaled run's are the raw ones with that limit > 0)
    shared_key = (omop, str(part), src_mtime)
    shared = _SHARED.get(shared_key, {}).pop(args.scale, None)
    if shared is not None:
        dims, orgs, rng = shared["dims"], shared["orgs"], shared["rng"]
    else:
        sub = args.scale == "raw"
        rng = con.sql(sketch_sql(["k_sp", "year", "month", "sx", "ag", "hi_h", "lo_h"], "r",
                                 "hi_h is not null or lo_h is not null")).df()
        dims = []
        for d, e in DIMS.items():  # one query per dimension (a union of all of them would run them at once)
            q = (sketch_sql_sub if sub else sketch_sql)(["k_sp", "year", "month", "cat"], f"(select *, {e} cat from r)")
            dims.append(con.sql(f"select k_sp, year, month, '{d}' dim, * exclude (k_sp, year, month) from ({q})").df())
        dims = pd.concat(dims, ignore_index=True)
        n_sub = "".join(f", count(*) filter (where {c}) n_{s}" for s, c in SUBSETS.items()) if sub else ""
        orgs = con.sql(f"select k_sp, org, count(*) n{n_sub} from r where org is not null group by all").df()
        if sub:
            dims = split_sub(dims, ["k_sp", "year", "month", "dim", "cat", "n", "p"])
            orgs = split_sub(orgs, ["k_sp", "org", "n"])
            _SHARED[shared_key] = {s: {"dims": dims[s], "orgs": orgs[s], "rng": rng[pd.to_numeric(
                rng[SUBSET_LIMIT[s]]).gt(0).fillna(False).to_numpy(bool)].reset_index(drop=True)} for s in SUBSETS}
            dims, orgs = dims["raw"], orgs["raw"]
    vals = con.sql(sketch_sql(["k_sp", "b"], f"(select *, round(lv / {BIN})::int b from r)", "lv is not null")).df()
    # time of day and weekday per SP (raw values only: the scaled runs have the same rows, or fewer), and the national
    # residual by hour and by weekday (does the value depend on when the sample was taken?)
    if args.scale == "raw":
        tod = pd.concat([
            con.sql(sketch_sql(["k_sp", "cat"], f"(select *, {HOUR_CAT} cat from r)")).df().assign(kind="hour"),
            con.sql(sketch_sql(["k_sp", "cat"], "(select *, coalesce(cast(dow as varchar), 'none') cat from r)")).df()
            .assign(kind="weekday")], ignore_index=True)
        todres = pd.concat([con.sql(f"""
            select {e} cat, round(greatest(least(lv - st.med, {RCLIP}), -{RCLIP}) / {BIN})::smallint rb, count(*) n
            from r join st using (sx, band) where lv is not null group by all""").df().assign(kind=kind)
            for kind, e in (("hour", HOUR_CAT), ("weekday", "coalesce(cast(dow as varchar), 'none')"))],
            ignore_index=True)
    else:
        tod = pd.DataFrame({"k_sp": pd.Series(dtype=str), "cat": pd.Series(dtype=str), "n": pd.Series(dtype="int64"),
                            "p": pd.Series(dtype=object), "kind": pd.Series(dtype=str)})
        todres = pd.DataFrame({"cat": pd.Series(dtype=str), "rb": pd.Series(dtype="int16"),
                               "n": pd.Series(dtype="int64"), "kind": pd.Series(dtype=str)})
    hu = con.sql("select h_unit, count(*) n from r where h_unit is not null group by all order by n desc limit 1").fetchall()
    cdir.mkdir(parents=True, exist_ok=True)
    out = {"strata": st, "jump": jump, "cells": cells, "res": res, "rng": rng, "dims": dims, "orgs": orgs, "vals": vals,
           "tod": tod, "todres": todres}
    for k, df in out.items():
        df.to_parquet(cdir / f"{k}.parquet", index=False)
    meta = {"omop": omop, "params": params, "base_mtime": src_mtime, "base": str(part), "h_unit": hu[0][0] if hu else None,
            "created": time.strftime("%Y-%m-%dT%H:%M:%S"), "pooled": pooled.to_dict()}
    meta_p.write_text(json.dumps(meta, indent=1, default=float) + "\n")
    log(f"OMOP {omop}: {int(cells['n'].sum())} rows -> {cdir} ({len(cells)} SP-months, {len(res)} residual bins)")
    return out | {"meta": meta}


# ---------------------------------------------------------------------------
# People gates: every published number covers >= MIN_N people
# ---------------------------------------------------------------------------


def people(df, keys, col):
    """Distinct people per `keys` from the sketches in `col`, capped at SKETCH (exact for the >= MIN_N test). A Series
    indexed by `keys` (groups without anyone: missing, i.e. 0)."""
    if df.empty:  # keep the key names (and dtypes) so merges and unstacks on `keys` still work
        if set(keys) <= set(df.columns):
            idx = pd.MultiIndex.from_frame(df[keys])
        else:
            idx = pd.MultiIndex.from_arrays([[]] * len(keys), names=keys)
        if len(keys) == 1:
            idx = idx.get_level_values(0)
        return pd.Series(np.zeros(0, dtype="int64"), index=idx)
    return _explode(df, keys, col).groupby(keys).size().clip(upper=SKETCH)


def add_people(target, src, keys, cols, prefix="P_"):
    """`target` with a people count per sketch column of `src` (grouped by `keys`), 0 where nobody. All the columns in
    one pass (long format: one explode and one group-by), not one per column: the cost is pandas' per-call overhead."""
    names = [prefix + c.removeprefix("p_") for c in cols]
    target = target.drop(columns=names, errors="ignore")
    if not cols:
        return target
    if src.empty:
        return target.assign(**{n: 0 for n in names})
    e = src[keys + list(cols)].melt(id_vars=keys, value_vars=list(cols), var_name="_c", value_name="_p")
    e = e.explode("_p")
    e = e[e["_p"].notna()].drop_duplicates()
    cnt = e.groupby(keys + ["_c"]).size().clip(upper=SKETCH).unstack("_c")
    cnt = cnt.reindex(columns=list(cols)).set_axis(names, axis=1).reset_index()
    target = target.merge(cnt, on=keys, how="left")
    for n in names:
        target[n] = target[n].fillna(0).astype(int)
    return target


# ---------------------------------------------------------------------------
# 3-4 Flags
# ---------------------------------------------------------------------------

def add_t(df):
    df = df[df["year"].notna() & df["month"].notna()].copy()
    df["t"] = df["year"].astype(int) * 12 + df["month"].astype(int) - 1
    return df


def scale_sfx(args):
    """'' for raw values, '_uln' / '_lln' for --scale uln / lln (file and cache names)."""
    return "" if args.scale == "raw" else f"_{args.scale}"


def fmt_counts(tmpl, events, expected, rows, show=True):
    """Fill a count flag's text: events, rows, rate (% of rows), exp_rate (% expected at the national rate), oe (the
    ratio, written x560 or x3.4). show=False: the events, the rate and the ratio are hidden (the events or the rest
    of the rows cover too few people)."""
    oe = events / expected if expected > 0 else float("nan")
    if not show:
        return tmpl.format(events=BELOW, rows=int(rows), rate=BELOW, exp_rate=100 * expected / rows, oe=BELOW)
    return tmpl.format(events=int(events), rows=int(rows), rate=f"{100 * events / rows:.1f}%",
                       exp_rate=100 * expected / rows, oe=f"{oe:.0f}" if oe >= 10 else f"{oe:.1f}")


def year_spans(years):
    """[2016, 2017, 2018, 2021] -> '2016..2018, 2021'."""
    out, a = [], years[0]
    for p, y in zip(years, years[1:] + [None]):
        if y != p + 1:
            out.append(str(a) if a == p else f"{a}..{p}")
            a = y
    return ", ".join(out)


def merge_years(rows, key_cols):
    """Merge consecutive-year flags of the same SP (and key) into one flag. The merged counts are shown only when every
    year's are (else a hidden year could be worked out as the total minus the shown years)."""
    if not rows:
        return []
    df = pd.DataFrame(rows).sort_values(key_cols + ["year"])
    out = []
    for _, g in df.groupby(key_cols, sort=False):
        run = [g.iloc[0]]
        for r in list(g.itertuples(index=False))[1:]:
            if r.year == run[-1].year + 1 and np.sign(r.effect) == np.sign(run[-1].effect):
                run.append(pd.Series(r._asdict()))
            else:
                out.append(run)
                run = [pd.Series(r._asdict())]
        out.append(run)
    merged = []
    for run in out:
        rows_ = sum(r["rows"] for r in run)
        first, last = run[0], run[-1]
        extra = {}
        if isinstance(first.get("tmpl"), str):  # counts: totals over the run
            ev, ex = sum(r["events"] for r in run), sum(r["expected"] for r in run)
            show = all(bool(r["show"]) for r in run)
            eff = math.log10(ev / ex) if ex > 0 else first["effect"]
            extra.update(detail=fmt_counts(first["tmpl"], ev, ex, rows_, show), events=ev, show=show)
        else:
            eff = sum(r["effect"] * r["rows"] for r in run) / rows_
        merged.append({**first.to_dict(), **extra, "rows": int(rows_), "effect": eff,
                       "start": int(first["year"]) * 12, "end": int(last["year"]) * 12 + 11,
                       "period": str(int(first["year"])) if len(run) == 1 else f"{int(first['year'])}..{int(last['year'])}"})
    return merged


def sp_months(cells):
    """Per SP: its months (t) with rows with a value and the sketches of those rows and of their outliers / the rest,
    for the people gates of periods (steps, episodes)."""
    c = add_t(cells)[["k_sp", "t", "n_v", "obs_out", "p_v", "p_out", "p_in"]]
    return {sp: g.set_index("t").sort_index() for sp, g in c.groupby("k_sp")}


def period_gate(m, t0, t1):
    """A period [t0, t1] of an SP's months `m`: its rows, whether they cover >= MIN_N people, and whether its row
    count can be shown (the rest of the years it touches is empty or covers >= MIN_N people, so that the year totals
    don't give the remainder away)."""
    ins = m[(m.index >= t0) & (m.index <= t1)]
    cover = m[(m.index >= (t0 // 12) * 12) & (m.index <= (t1 // 12) * 12 + 11)]
    rest = cover[~cover.index.isin(ins.index)]
    rows = int(ins["n_v"].sum())
    ok = len(pset(ins["p_v"])) >= MIN_N
    rows_ok = rest["n_v"].sum() == 0 or len(pset(rest["p_v"])) >= MIN_N
    return rows, ok, rows_ok


def detect(omop, data, args, labels, raw_cy=None):
    """Flags, the per SP x year table, the range table, national limits, monthly series and per-SP totals. Every
    number that reaches an output passes a people gate here (see the People gates section). raw_cy: the raw run's
    SP x year table, for a x ULN / x LLN run: its year is shown only when the rows the scaled run leaves out (no
    limit) are none or >= MIN_N people, so that the two runs' row counts don't give that remainder away."""
    cells, res, rng, dims, st = (data[k] for k in ("cells", "res", "rng", "dims", "strata"))
    p_jump = float(data["jump"]["p_jump"].iloc[0])
    flags = []
    lshift, lstep, lrange = math.log10(args.shift), math.log10(args.step), math.log10(args.range_margin)
    pcols = [f"p_{k}" for k in CELL_KINDS]

    # --- per SP x year table, with the people of each kind of row; a year is published when its rows with a value
    # cover >= MIN_N people
    cyr = cells[cells["year"].notna()]
    cy = cyr.groupby(["k_sp", "year"], as_index=False).sum(numeric_only=True)
    cy = cy.drop(columns=[c for c in ("month",) if c in cy.columns])
    cy = add_people(cy, cyr, ["k_sp", "year"], pcols)
    cy["pub"] = pub(cy["P_v"])
    if raw_cy is not None and args.scale in ("uln", "lln"):
        x = "xhi" if args.scale == "uln" else "xlo"
        rem = raw_cy[["k_sp", "year", "n_v", "n_hi" if x == "xhi" else "n_lo", f"P_{x}"]].copy()
        rem.columns = ["k_sp", "year", "raw_n_v", "raw_n_lim", "raw_P_x"]
        cy = cy.merge(rem, on=["k_sp", "year"], how="left")
        gap = cy["raw_n_v"].fillna(0) - cy["raw_n_lim"].fillna(0)
        cy["pub"] &= (gap <= 0) | pub(cy["raw_P_x"].fillna(0))
    sh = group_median(res[res["year"].notna()], ["k_sp", "year"], "rb")
    sh["shift"] = sh["med"] * BIN
    cy = cy.merge(sh[["k_sp", "year", "shift"]], on=["k_sp", "year"], how="left")
    # national rates: over the rows with QC / outcome information (the flag thresholds), and over the rows with a value
    # (shown: every shown share has the rows with a value as its base)
    oc_sum = cells[["oc_said_normal", "oc_said_abnormal", "oc_flipped"]].sum().sum()
    nat_qc = cells["qc_fail"].sum() / max(cells["n_qc"].sum(), 1)
    nat_oc = oc_sum / max(cells["n_oc"].sum(), 1)
    nat_qc_v = cells["qc_fail"].sum() / max(cells["n_v"].sum(), 1)
    nat_oc_v = oc_sum / max(cells["n_v"].sum(), 1)
    cy["oe_out"] = cy["obs_out"] / cy["exp_out"].where(cy["exp_out"] > 0)
    cy["exp_jump"] = cy["n_j"] * p_jump
    cy["oe_jump"] = cy["obs_jump"] / cy["exp_jump"].where(cy["exp_jump"] > 0)
    cy["qc_rate"] = cy["qc_fail"] / cy["n_qc"].where(cy["n_qc"] > 0)
    cy["oc_mis"] = cy[["oc_said_normal", "oc_said_abnormal", "oc_flipped"]].sum(axis=1)
    cy["oc_rate"] = cy["oc_mis"] / cy["n_oc"].where(cy["n_oc"] > 0)
    # each share shown only when its part and the rest are empty or >= MIN_N people
    for name, k, pk, n, pc in (("ok_out", "obs_out", "P_out", "n_v", "P_in"),
                               ("ok_jump", "obs_jump", "P_jump", "n_v", "P_nojump"),
                               ("ok_qc", "qc_fail", "P_qcf", "n_v", "P_qcp"),
                               ("ok_oc", "oc_mis", "P_ocm", "n_v", "P_ocok"),
                               ("ok_ocf", "n_ocf", "P_ocf", "n_v", "P_ocnf"),
                               ("ok_oca", "n_oca", "P_oca", "n_v", "P_ocna"),
                               ("ok_above", "above", "P_above", "n_hi", "P_nabove"),
                               ("ok_below", "below", "P_below", "n_lo", "P_nbelow")):
        cy[name] = cy["pub"] & share_ok(cy[k], cy[pk], cy[n] - cy[k], cy[pc])
    up = group_mode_p(rng[rng["lhi"].notna() & rng["year"].notna()], ["k_sp", "year"], "lhi")
    up = up[pub(up["P_mode"])]  # the typical limit of a year: shown when >= MIN_N people carry it
    cy = cy.merge(up[["k_sp", "year", "mode"]].rename(columns={"mode": "lhi_mode"}), on=["k_sp", "year"], how="left")
    # per SP over its published years (lab totals: a sum of shown years only)
    cpub = cyr.merge(cy.loc[cy["pub"], ["k_sp", "year"]], on=["k_sp", "year"])
    cs = cpub.groupby("k_sp", as_index=False)[["n_v", "above", "n_hi", "below", "n_lo"]].sum()
    cs = add_people(cs, cpub, ["k_sp"], ["p_v", "p_above", "p_nabove", "p_below", "p_nbelow"])

    def base_flag(kind, sp, year, rows, effect, detail, events=None, expected=None, tmpl=None, show=True):
        return {"omop": omop, "kind": kind, "k_sp": sp, "year": int(year), "rows": int(rows), "effect": effect,
                "detail": detail, "events": events, "expected": expected, "tmpl": tmpl, "show": show}

    def count_flag(kind, r, rows, events, expected, tmpl, show):
        oe = events / expected
        return base_flag(kind, r.k_sp, r.year, rows, math.log10(oe),
                         fmt_counts(tmpl, events, expected, rows, show), events, expected, tmpl, show)

    # shift: one flag per SP, over its published years off national (a level, often the lab's patient mix)
    judged = cy[cy["pub"] & (cy["n_v"] >= args.min_cell) & cy["shift"].notna()]
    for sp, g in judged.groupby("k_sp"):
        off = g[g["shift"].abs() >= lshift]
        if off.empty:
            continue
        side = np.sign(np.average(off["shift"], weights=off["n_v"]))
        off = off[np.sign(off["shift"]) == side]
        eff = float(np.average(off["shift"], weights=off["n_v"]))
        yrs = sorted(int(y) for y in off["year"])
        flags.append({"omop": omop, "kind": "shift", "k_sp": sp, "rows": int(off["n_v"].sum()), "effect": eff,
                      "start": yrs[0] * 12, "end": yrs[-1] * 12 + 11, "period": year_spans(yrs),
                      "detail": f"median {fx(eff)} vs national (same sex and age) " + (
                          f"in {yrs[0]}" if len(yrs) == 1 else
                          f"in {len(yrs)} of {len(g)} years ({fx(off['shift'].min())} to {fx(off['shift'].max())})")
                                + ": a steady level, often the lab's patients (who gets tested), or its method"})
    # the national rate a count flag quotes (and its O/E rests on) must itself come from >= MIN_N people
    nat_ok = {k: has_people(cells[f"p_{k}"], MIN_N) for k in ("out", "jump", "qcf", "ocm")}
    # outliers, person jumps, qc fails, outcome: the events themselves must cover >= MIN_N people (a hard condition: a
    # burst from a few people is not flagged at all)
    rows = [count_flag("outliers", r, r.n_v, r.obs_out, r.exp_out,
                       "{events} of {rows} values ({rate}) are extreme for this test (outside the national "
                       "fences, same sex and age); nationally {exp_rate:.2f}% ({oe}x expected)", r.ok_out)
            for r in cy.itertuples() if nat_ok["out"] and r.pub and r.P_out >= MIN_N and r.obs_out >= args.min_events
            and pd.notna(r.oe_out) and r.oe_out >= args.oe]
    flags += merge_years(rows, ["k_sp", "kind"])
    rows = [count_flag("person_jump", r, r.n_v, r.obs_jump, r.exp_jump,
                       "{events} of {rows} values ({rate}) are far from the same person's other values of "
                       "this test; nationally {exp_rate:.2f}% ({oe}x expected)", r.ok_jump)
            for r in cy.itertuples() if nat_ok["jump"] and r.pub and r.P_jump >= MIN_N and r.obs_jump >= args.min_events
            and pd.notna(r.oe_jump) and r.oe_jump >= args.oe]
    flags += merge_years(rows, ["k_sp", "kind"])
    if nat_qc >= 0:
        rows = [count_flag("qc_fail", r, r.n_v, r.qc_fail, r.n_v * max(nat_qc_v, 1e-4),
                           "{events} of {rows} values ({rate}) fail the engine's QC (QC_PASS = 0); nationally " +
                           f"{100 * nat_qc_v:.2f}%", r.ok_qc)
                for r in cy.itertuples() if nat_ok["qcf"] and r.pub and r.P_qcf >= MIN_N and r.qc_fail >= args.min_events
                and pd.notna(r.qc_rate) and r.qc_rate >= args.oe * nat_qc and r.qc_rate - nat_qc >= 0.01]
        flags += merge_years(rows, ["k_sp", "kind"])
    rows = []
    for r in cy.itertuples():
        if nat_ok["ocm"] and r.pub and r.P_ocm >= MIN_N and r.oc_mis >= args.min_events and pd.notna(r.oc_rate) \
                and r.oc_rate >= args.outcome_rate and r.oc_rate >= args.oe * nat_oc:
            parts = [(r.oc_said_normal, "N where the range says H/L"), (r.oc_said_abnormal, "H/L where the range says N"),
                     (r.oc_flipped, "H/L the wrong way")]
            main = max(parts)[1]
            rows.append(count_flag("outcome", r, r.n_v, r.oc_mis, r.n_v * max(nat_oc_v, 1e-4),
                                   "TEST_OUTCOME (H/L/N) disagrees with the row's own reference limits in {events} "
                                   "of {rows} values ({rate}; nationally {exp_rate:.1f}%), mostly " + main, r.ok_oc))
    flags += merge_years(rows, ["k_sp", "kind"])

    # --- monthly series: steps and episodes (each side of a step, and an episode and the months around it, must cover
    # >= MIN_N people)
    months = sp_months(cells)
    rm = add_t(res)
    cm = add_t(cells)
    mm = group_median(rm, ["k_sp", "t"], "rb")
    mm["m"] = mm["med"] * BIN
    mm = mm.merge(cm.groupby(["k_sp", "t"], as_index=False)[["obs_out", "exp_out"]].sum(), on=["k_sp", "t"], how="left")
    mm = mm[mm["rows"] >= args.min_month]
    rng_t = add_t(rng)
    rng_by_sp = {sp: g for sp, g in rng_t.groupby("k_sp")}
    series = {}
    for sp, s in mm.sort_values(["k_sp", "t"]).groupby("k_sp", sort=False):
        mo = months.get(sp)
        # runs of months with data (a new run after more than MAX_GAP missing months); steps and episodes only on
        # runs of >= --min-seg months, so that a few scattered early months don't make a "step" at the real start
        run = np.concatenate([[0], np.cumsum(np.diff(s["t"].to_numpy()) > MAX_GAP + 1)])
        long = np.bincount(run)[run] >= args.min_seg
        series[sp] = s.assign(run=run, long=long)
        if not long.any() or mo is None:
            continue
        s = s[long].assign(run=run[long])
        x = s["m"].to_numpy()
        n = len(x)
        if n == 0:
            continue
        run = s["run"].to_numpy()
        # month-to-month noise of the SP's monthly medians, within runs (robust to one step)
        dif = np.diff(x)[np.diff(run) == 0]
        noise = 1.4826 * np.median(np.abs(dif)) / math.sqrt(2) if len(dif) > 1 else 0
        noise = max(noise, BIN / 2)
        # step: the break that best splits the series (difference of means, weighted by segment sizes), its size as
        # the difference of the two segments' medians
        step = None
        if n >= 2 * args.min_seg:
            cs_ = np.concatenate([[0], np.cumsum(x)])
            best = None
            for k in range(args.min_seg, n - args.min_seg + 1):
                dm = (cs_[n] - cs_[k]) / (n - k) - cs_[k] / k
                w = abs(dm) * math.sqrt(k * (n - k) / n)
                if best is None or w > best[0]:
                    best = (w, k)
            k = best[1]
            d = np.median(x[k:]) - np.median(x[:k])
            tail = np.median(x[-args.min_seg:]) - np.median(x[:k])
            tb, te, ts0 = int(s["t"].iloc[k]), int(s["t"].iloc[-1]), int(s["t"].iloc[0])
            rows_after, ok_after, rows_ok = period_gate(mo, tb, te)
            ok_before = period_gate(mo, ts0, tb - 1)[1]
            if abs(d) >= lstep and abs(d) / noise >= args.step_z and abs(tail) >= abs(d) / 2 and ok_after \
                    and ok_before:
                step = (k, tb, d)
                # did the reference limit change at the same time? (the SP's main limit and sex x age group; each
                # typical limit shown only when >= MIN_N people carry it)
                r_sp = rng_by_sp.get(sp, rng_t.iloc[:0])
                detail = f"median {fx(d)} from {ym(tb)} on, for good ({abs(d) / noise:.0f}x its month-to-month noise)"
                if run[k] != run[k - 1]:
                    detail += (f"; after a gap in the data (no month with >= {args.min_month} rows between "
                               f"{ym(s['t'].iloc[k - 1])} and {ym(tb)}): a new system, or a data problem?")
                if len(r_sp):
                    rs, col, lim, grp = main_limit(r_sp)
                    before = rs[(rs["t"] < tb) & (rs["t"] >= tb - 12)]
                    after = rs[(rs["t"] >= tb) & (rs["t"] < tb + 12)]
                    if len(before) and len(after):
                        hb = before.groupby(col)["n"].sum().idxmax()
                        ha = after.groupby(col)["n"].sum().idxmax()
                        if len(pset(before.loc[before[col] == hb, "p"])) >= MIN_N and \
                                len(pset(after.loc[after[col] == ha, "p"])) >= MIN_N:
                            if abs(ha - hb) >= math.log10(args.range_step):
                                detail += (f"; {lim} limit changed too ({grp}: {fnum(10 ** hb)} -> {fnum(10 ** ha)}): "
                                           f"method change?")
                            else:
                                detail += f"; {lim} limit unchanged ({grp}: {fnum(10 ** hb)}): drift or data problem?"
                flags.append({"omop": omop, "kind": "step", "k_sp": sp, "rows": rows_after, "rows_show": rows_ok,
                              "effect": d, "start": tb, "end": te, "period": f"from {ym(tb)}", "detail": detail})
        # episodes: months off the SP's own baseline (per segment when there is a step) by >= x--shift and >=
        # --episode-z noise units, or with an outlier burst, that return to the baseline
        basem = np.full(n, np.median(x))
        if step is not None:
            basem[:step[0]], basem[step[0]:] = np.median(x[:step[0]]), np.median(x[step[0]:])
        oe = (s["obs_out"] / s["exp_out"].where(s["exp_out"] > 0)).to_numpy()
        odd = (np.abs(x - basem) >= max(lshift, args.episode_z * noise)) | (
            (s["obs_out"].to_numpy() >= args.min_events) & (np.nan_to_num(oe) >= args.oe))
        ts = s["t"].to_numpy()
        i = 0
        while i < n:
            if not odd[i]:
                i += 1
                continue
            j = i
            while j + 1 < n and odd[j + 1] and ts[j + 1] - ts[j] <= 2:
                j += 1
            length = ts[j] - ts[i] + 1
            ends_series = j >= n - 2
            covered_by_step = step is not None and abs(ts[i] - step[1]) <= 3 and ends_series
            rows_ep, ok_ep, rows_ok = period_gate(mo, int(ts[i]), int(ts[j]))
            base_ok = len(pset(mo.loc[~mo.index.isin(range(int(ts[i]), int(ts[j]) + 1)), "p_v"])) >= MIN_N
            if length >= args.episode_months and not ends_series and not covered_by_step and ok_ep and base_ok:
                seg = s.iloc[i:j + 1]
                d = np.median(x[i:j + 1] - basem[i:j + 1])
                o, e = seg["obs_out"].sum(), seg["exp_out"].sum()
                detail = (f"median {fx(d)} vs the lab's own usual level for {int(ts[j] - ts[i] + 1)} months, then "
                          f"back to it")
                mseg = mo[(mo.index >= ts[i]) & (mo.index <= ts[j])]
                if e > 0 and o >= args.min_events and len(pset(mseg["p_out"])) >= MIN_N:
                    detail += f"; outliers {o / e:.1f}x expected"
                flags.append({"omop": omop, "kind": "episode", "k_sp": sp, "rows": rows_ep, "rows_show": rows_ok,
                              "effect": d, "start": int(ts[i]), "end": int(ts[j]),
                              "period": f"{ym(ts[i])}..{ym(ts[j])}", "detail": detail})
            i = j + 1

    # --- ranges: SP typical limit vs national, per sex x minor/adult; and changes between years. A group's rows are
    # shown when it covers >= MIN_N people, its typical limit when >= MIN_N people carry it, the share at the typical
    # limit when also the rest is empty or >= MIN_N people
    range_rows, range_dev = [], []
    nat = {}
    # the limits are the same in every run: only the raw run reports them. Only the published years count, so that a
    # lab's totals over all years add up to its shown years (a hidden year can't be worked out as the difference)
    rng_pub = rng.merge(cy.loc[cy["pub"], ["k_sp", "year"]], on=["k_sp", "year"]) if args.scale == "raw" else rng.iloc[:0]
    # per SP over its published years: rows with a value but without that limit (the remainder of its limit groups)
    rem_x = add_people(cs[["k_sp", "n_v", "n_hi", "n_lo"]].copy(), cpub, ["k_sp"], ["p_xhi", "p_xlo"])
    rem_sk = {c: merge_sketch(cpub, ["k_sp"], f"p_{c}") for c in ("xhi", "xlo")}
    for lim in ("lhi", "llo"):
        rr = rng_pub[rng_pub[lim].notna()]
        if rr.empty:
            continue
        natm = group_mode_p(rr, ["sx", "ag"], lim)
        natm = natm.assign(nat_ok=pub(natm["P_mode"]))
        spm = group_mode_p(rr, ["k_sp", "sx", "ag"], lim)
        spm = spm.merge(natm[["sx", "ag", "mode", "rows", "nat_ok"]].rename(columns={"mode": "nat", "rows": "nat_rows"}),
                        on=["sx", "ag"])
        spm["rows_ok"] = pub(spm["P_rows"])
        # secondary suppression per SP: its hidden groups plus the rows without this limit (shown totals minus shown
        # groups) must together be nobody or >= MIN_N people
        gsk = merge_sketch(rr, ["k_sp", "sx", "ag"]).rename("p").reset_index()
        spm = spm.merge(gsk, on=["k_sp", "sx", "ag"], how="left")
        xs, xc = ("xhi", "n_hi") if lim == "lhi" else ("xlo", "n_lo")
        for sp, ix in spm.groupby("k_sp").groups.items():
            g = spm.loc[ix, ["rows", "p"]].rename(columns={"rows": "n"})
            ok = spm.loc[ix, "rows_ok"].to_numpy()
            rx = rem_x.loc[rem_x["k_sp"] == sp]
            n_x = int((rx["n_v"] - rx[xc]).sum()) if len(rx) else 0
            if n_x > 0:  # the remainder: a hidden cell from the start
                g = pd.concat([g, pd.DataFrame({"n": [n_x], "p": [rem_sk[xs].get(sp, [])]})], ignore_index=True)
                ok = np.append(ok, False)
            spm.loc[ix, "rows_ok"] = suppress_group(g, ok)[:len(ix)]
        spm["typ_ok"] = pub(spm["P_mode"])  # a limit value, not a count: shown whenever >= MIN_N people carry it
        spm["share_ok"] = spm["typ_ok"] & share_ok(spm["mode_n"], spm["P_mode"], spm["rows"] - spm["mode_n"],
                                                   spm["P_rest"])
        for r in natm[natm["nat_ok"]].itertuples():
            g = rr[(rr["sx"] == r.sx) & (rr["ag"] == r.ag)]
            within = g.loc[(g[lim] - r.mode).abs() <= math.log10(1.1), "n"].sum() / g["n"].sum()
            nat[(lim, r.sx, r.ag)] = (r.mode, r.rows, within)
        for r in spm.itertuples():
            range_rows.append({"limit": "upper" if lim == "lhi" else "lower", "sex": sex_label(r.sx), "age": r.ag,
                               "k_sp": r.k_sp, "rows": int(r.rows), "rows_ok": bool(r.rows_ok),
                               "sp_typical": 10 ** r.mode if r.typ_ok else np.nan,
                               "sp_share_at_typical": r.mode_share if r.share_ok else np.nan,
                               "share_ok": bool(r.share_ok),
                               "national_typical": 10 ** r.nat if r.nat_ok else np.nan,
                               "x_vs_national": r.mode - r.nat if r.typ_ok and r.nat_ok else np.nan})
        # adults only: children's limits change with age within "minor", so its typical limit mixes ages
        dev = spm[(spm["ag"] == "adult") & spm["typ_ok"] & spm["nat_ok"] & (spm["rows"] >= args.min_cell)
                  & ((spm["mode"] - spm["nat"]).abs() >= lrange)]
        range_dev.append(dev.assign(lim=lim))
    # one flag per SP: its adult ranges vs national, the limits off by >= x--range-margin driving the effect
    if range_dev:
        dev = pd.concat(range_dev, ignore_index=True)
        rr = pd.DataFrame(range_rows)
        for sp, g in dev.groupby("k_sp"):
            own = rr[(rr["k_sp"] == sp) & (rr["age"] == "adult")]

            def rng_txt(col):
                parts = []
                for sx in ("F", "M"):
                    o = own[own["sex"] == sx].set_index("limit")[col]
                    if len(o) and o.notna().any():
                        parts.append(f"{sx} {fmt_range(o.get('lower'), o.get('upper'))}")
                return " ".join(parts)
            main = g.loc[(g["mode"] - g["nat"]).abs().idxmax()]
            g_ok = g[g["rows_ok"]]  # rows: a sum of group rows the ranges table shows
            flags.append({"omop": omop, "kind": "range", "k_sp": sp, "rows_show": len(g_ok) > 0,
                          "rows": int(g_ok.groupby(["sx", "ag"])["rows"].max().sum()) if len(g_ok) else
                          int(g.groupby(["sx", "ag"])["rows"].max().sum()),
                          "effect": float(main["mode"] - main["nat"]), "start": None, "end": None, "period": "all years",
                          "detail": f"adult range {rng_txt('sp_typical')} vs national {rng_txt('national_typical')}"})
    # range changes between consecutive years, in the SP's main sex x age group (both years' typical limits carried by
    # >= MIN_N people)
    rc = []
    ry = rng_pub
    # per SP, as main_limit(): the upper limit (lower when it has none), adults when it has any, its largest group
    has_hi = ry.groupby("k_sp")["lhi"].apply(lambda x: x.notna().any())
    ry = ry.assign(col=np.where(ry["k_sp"].map(has_hi).astype(bool), "lhi", "llo"))
    ry = ry.assign(lv=np.where(ry["col"] == "lhi", ry["lhi"], ry["llo"]))
    ry = ry[ry["lv"].notna()]
    grp_n = ry.groupby(["k_sp", "sx", "ag"], as_index=False)["n"].sum().assign(adult=lambda d: d["ag"] == "adult")
    main = grp_n.sort_values(["adult", "n"], ascending=False).drop_duplicates("k_sp")[["k_sp", "sx", "ag"]]
    ymode = group_mode_p(ry.merge(main, on=["k_sp", "sx", "ag"]), ["k_sp", "sx", "ag", "year"], "lv")
    ymode = ymode[(ymode["rows"] >= args.min_cell) & pub(ymode["P_mode"])].sort_values(["k_sp", "year"])
    for (sp, sx_, ag_), yr in ymode.groupby(["k_sp", "sx", "ag"]):
        lim = "upper" if has_hi[sp] else "lower"
        grp = f"{sex_label(sx_)} {ag_}"
        for a, b in zip(yr.itertuples(), list(yr.itertuples())[1:]):
            if b.year == a.year + 1 and abs(b.mode - a.mode) >= math.log10(args.range_step):
                # its rows are shown when the group's other years are nobody or >= MIN_N people (the group's total
                # over all years is in the ranges table)
                oth = ry[(ry["k_sp"] == sp) & (ry["sx"] == sx_) & (ry["ag"] == ag_) & (ry["year"] != b.year)]
                rc.append({"omop": omop, "kind": "range_change", "k_sp": sp, "rows": int(b.rows),
                           "rows_show": len(oth) == 0 or len(pset(oth["p"])) >= MIN_N,
                           "effect": b.mode - a.mode, "start": int(b.year) * 12, "end": int(b.year) * 12 + 11,
                           "period": f"{int(a.year)}->{int(b.year)}",
                           "detail": f"typical {lim} limit {fnum(10 ** a.mode)} -> {fnum(10 ** b.mode)} ({grp})"})
    flags += rc

    # --- causes
    ctx = cause_context(dims)
    for fl in flags:
        fl["cause"] = cause(fl, ctx, labels, args)
    if args.scale == "raw":  # a reporting change: the same rows in every run, flagged once
        flags += outcome_flags(omop, cy, args)
    fdf = flag_frame(flags, labels)
    cy["sp"] = cy["k_sp"].map(labels.sp)
    cs["sp"] = cs["k_sp"].map(labels.sp)
    ranges = pd.DataFrame(range_rows)
    if len(ranges):
        ranges["sp"] = ranges["k_sp"].map(labels.sp)
    return fdf, cy, ranges, nat, series, cs


def outcome_flags(omop, cy, args):
    """outcome_shift: an SP's share of values with a TEST_OUTCOME changes by >= --oc-step between two consecutive
    published years (both shares shown, both years >= --min-cell rows): it started or stopped sending outcomes (from or
    to none at all), or, when its abnormal share (H / L / A, shown in both years) held within a quarter, only N: the
    lab started (stopped) sending normal results, which fills or empties the 'no outcome' rows without any change in
    the patients."""
    flags = []
    c = cy[cy["pub"]].sort_values(["k_sp", "year"])
    for sp, g in c.groupby("k_sp"):
        for a, b in zip(g.itertuples(), list(g.itertuples())[1:]):
            if b.year != a.year + 1 or not (a.ok_ocf and b.ok_ocf) or min(a.n_v, b.n_v) < args.min_cell:
                continue
            fa, fb = a.n_ocf / a.n_v, b.n_ocf / b.n_v
            if abs(fb - fa) < args.oc_step:
                continue
            what = "started" if fb > fa else "stopped"
            extra = ""
            if a.ok_oca and b.ok_oca:
                aa, ab_ = a.n_oca / a.n_v, b.n_oca / b.n_v
                extra = f"; H/L/A {100 * aa:.0f}% -> {100 * ab_:.0f}%"
            if min(fa, fb) < 0.01:
                extra += f": it {what} sending outcomes"
            elif extra and abs(ab_ - aa) <= 0.25 * max(aa, ab_) + 0.02:  # the abnormal share held: the change is in N
                extra += f": it {what} sending N (normal) results"
            flags.append({"omop": omop, "kind": "outcome_shift", "k_sp": sp, "rows": int(b.n_v), "effect": fb - fa,
                          "start": int(b.year) * 12, "end": int(b.year) * 12 + 11,
                          "period": f"{int(a.year)}->{int(b.year)}", "cause": "",
                          "detail": f"values with an outcome (TEST_OUTCOME) {100 * fa:.0f}% -> {100 * fb:.0f}%{extra}"
                                    ": a reporting change, not a change in values"})
    return flags


FLAG_COLS = ["omop", "kind", "sp", "period", "rows", "effect_x", "detail", "cause", "score", "show", "rows_show",
             "rank", "k_sp", "start", "end"]
FX_KINDS = ("shift", "step", "episode", "range", "range_change")  # effect as a factor (x1.2, /1.3)


def flag_frame(flags, labels):
    """Flag dicts -> the flags table: lab names, the effect as text, the score (|effect| x log10 rows) and its rank,
    most important first; hidden where a flag's counts or rows cover too few people (show / rows_show)."""
    fdf = pd.DataFrame(flags)
    cols = FLAG_COLS
    if len(fdf):
        for c in ("show", "rows_show"):
            fdf[c] = fdf[c].fillna(True).astype(bool) if c in fdf.columns else True
        if "cause" not in fdf.columns:
            fdf["cause"] = ""
        fdf["sp"] = fdf["k_sp"].map(labels.sp)
        fdf["effect_x"] = fdf.apply(lambda r: fx(r["effect"]) if r["kind"] in FX_KINDS else
                                    f"{100 * r['effect']:+.0f} pts" if r["kind"] in ("location_shift", "outcome_shift") else
                                    f"{10 ** r['effect']:.1f}x", axis=1)
        fdf["score"] = (fdf["effect"].abs() * np.log10(fdf["rows"].clip(lower=1) + 1)).round(3)
        fdf["rank"] = fdf["score"]  # internal sort key, never written
        fdf = fdf.sort_values("score", ascending=False)
        # hidden: the ratio of a count flag whose events (or the rest) cover too few people, the rows of a period whose
        # neighbouring months do; the score is made of both, so it goes too
        fdf["effect_x"] = fdf["effect_x"].where(fdf["show"], BELOW)
        fdf["rows"] = fdf["rows"].astype(object).where(fdf["rows_show"], BELOW)
        fdf["score"] = fdf["score"].astype(object).where(fdf["show"] & fdf["rows_show"], BELOW)
        for c in ("start", "end"):
            if c not in fdf.columns:
                fdf[c] = None
        return fdf[cols]
    return pd.DataFrame(columns=cols)


def cause_context(dims):
    """The category counts as integer arrays, once per OMOP: each (dim, category) a code; per SP its rows' month, code,
    count and people sketch; totals per code. A flag's cause is then a few bincounts, and its people gates a few
    set unions."""
    dt = add_t(dims)
    cat = dt["cat"].astype(object).where(dt["cat"].notna(), "NA").astype(str)
    # codes in sorted (dim, category) order, not in the order of the rows: cause() breaks ties by code (in a
    # two-category dimension both categories always change by the same share), so the cause doesn't follow duckdb's
    # group-by order
    code, uniq = pd.factorize(pd.Series(list(zip(dt["dim"], cat))), sort=True)
    k = len(uniq)
    dim_id, dim_names = pd.factorize(pd.Series([u[0] for u in uniq]))
    n = dt["n"].to_numpy(float)
    t = dt["t"].to_numpy(float)
    sk = dt["p"].to_numpy(object)
    sp_id, sp_keys = pd.factorize(dt["k_sp"])
    order = np.argsort(sp_id, kind="stable")
    bounds = np.searchsorted(sp_id[order], np.arange(len(sp_keys) + 1))
    per_sp = {}
    for i, sp in enumerate(sp_keys):
        ix = order[bounds[i]:bounds[i + 1]]
        per_sp[sp] = (t[ix], code[ix], n[ix], np.bincount(code[ix], n[ix], k), sk[ix])
    return {"k": k, "uniq": uniq, "dim_id": dim_id, "n_dim": len(dim_names), "dim_names": dim_names,
            "total": np.bincount(code, n, k),
            "per_sp": per_sp, "code": code, "sk": sk, "sp_id": sp_id, "sp_keys": sp_keys}


def has_people(sketches, need):
    """True when the sketches together cover >= `need` people (stops as soon as they do)."""
    seen = set()
    for s in sketches:
        if has_ids(s):
            seen.update(int(x) for x in s)
            if len(seen) >= need:
                return True
    return False


def cause(fl, ctx, labels, args):
    """The category whose share changed most between the flagged period and the SP's other periods (or between the SP
    and the other SPs, when there is no period or too little else). Both shares must be publishable: the category and
    the rest of its dimension, in the period and in the reference, each empty or >= MIN_N people."""
    sp = fl["k_sp"]
    if sp not in ctx["per_sp"]:
        return ""
    t, code, n, own, sk = ctx["per_sp"][sp]
    k, dim_id, n_dim = ctx["k"], ctx["dim_id"], ctx["n_dim"]
    a = None
    if fl.get("start") is not None and pd.notna(fl.get("start")):
        m = (t >= fl["start"]) & (t <= fl["end"])
        a = np.bincount(code[m], n[m], k)
        b = own - a
        ref = "the lab's other periods"
        if b.sum() < args.min_cell * len(DIMS):
            a = None
    if a is None:  # no period (range), or too little outside it: this SP vs the others
        m = None
        a, b, ref = own, ctx["total"] - own, "other labs"
    sa, sb = np.bincount(dim_id, a, n_dim)[dim_id], np.bincount(dim_id, b, n_dim)[dim_id]
    ok = (sa >= args.min_cell) & (sb >= args.min_cell)
    if not ok.any():
        return ""
    with np.errstate(divide="ignore", invalid="ignore"):
        pa, pb = np.where(ok, a / sa, 0.0), np.where(ok, b / sb, 0.0)
    diff = np.where(ok, pa - pb, 0.0)
    dn = list(ctx["dim_names"])
    if ref == "other labs" and "time" in dn:  # labs differ in when they sample by design: a cause only over time
        diff[dim_id == dn.index("time")] = 0.0
    own_dim = dim_id[code]
    other = ctx["sp_id"] != ctx["sp_keys"].get_loc(sp) if m is None else None
    # the largest changes first (ties: the lowest code, i.e. the first category in sorted order); the first one whose
    # shares can be shown
    for i in np.argsort(-np.round(np.abs(diff), 12), kind="stable")[:5]:
        if abs(diff[i]) < 0.1:
            return ""
        same, rest = code == i, (own_dim == dim_id[i]) & (code != i)
        if m is not None:
            parts = [(a[i], sk[same & m]), (sa[i] - a[i], sk[rest & m]), (b[i], sk[same & ~m]), (sb[i] - b[i], sk[rest & ~m])]
        else:  # the other labs: the global rows of the other SPs
            g_same = ctx["code"] == i
            g_rest = (dim_id[ctx["code"]] == dim_id[i]) & ~g_same
            parts = [(a[i], sk[same]), (sa[i] - a[i], sk[rest]),
                     (b[i], ctx["sk"][g_same & other]), (sb[i] - b[i], ctx["sk"][g_rest & other])]
        if all(rows == 0 or has_people(s, MIN_N) for rows, s in parts):
            dim, cat = ctx["uniq"][i]
            name = labels.name(dim, cat) if dim in ("test", "unit", "note") else ("NA" if pd.isna(cat) else str(cat))
            return f"{DIM_LABEL.get(dim, dim)} {name}: {100 * pb[i]:.0f}% of rows in {ref} -> {100 * pa[i]:.0f}% here"
    return ""


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------


def fmt_range(lo, hi):
    if pd.notna(lo) and pd.notna(hi):
        return f"{fnum(lo)}-{fnum(hi)}"
    return f"<{fnum(hi)}" if pd.notna(hi) else (f">{fnum(lo)}" if pd.notna(lo) else "")






# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------

HOUR_ORDER = ["none", "00:00"] + [f"{h:02d}" for h in range(24)]
DOW_ORDER = ["1", "2", "3", "4", "5", "6", "7", "none"]
DOW_NAME = dict(zip(DOW_ORDER, ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun", "none"]))


def timing_table(raw, labels):
    """When the samples were taken: per SP (all years) and for all labs, the share of rows per hour of the day and per
    weekday. A share is shown when it and the rest of the SP's rows are each nobody or >= MIN_N people, and then the
    hidden cells of an SP together must be nobody or >= MIN_N people (secondary suppression), so that no hidden cell
    is the difference of the shown ones. For all labs also the median value per hour / weekday vs all (same sex x
    age), from the residuals. Returns one row per (sp, kind, cat)."""
    tod, todres = raw.get("tod"), raw.get("todres")
    if tod is None or tod.empty:
        return pd.DataFrame()
    nat = tod.groupby(["kind", "cat"], as_index=False)["n"].sum()
    nat = nat.merge(merge_sketch(tod, ["kind", "cat"]).rename("p").reset_index(), on=["kind", "cat"], how="left")
    parts = [tod.assign(sp=tod["k_sp"].map(labels.sp)), nat.assign(k_sp="__all__", sp="all labs")]
    out = []
    for (sp, kind), g in pd.concat(parts, ignore_index=True).groupby(["k_sp", "kind"], sort=False):
        g = g.reset_index(drop=True)
        sets = [pset([p]) for p in g["p"]]
        tot = g["n"].sum()
        if len(set().union(*sets)) < MIN_N:
            continue
        ok = []
        for i in range(len(g)):
            rest = set().union(*(sets[:i] + sets[i + 1:]))
            ok.append(bool(share_ok(g["n"].iloc[i], len(sets[i]), tot - g["n"].iloc[i], len(rest))))
        g["ok"] = suppress_group(g[["n", "p"]], np.array(ok))
        g["pct"] = 100 * g["n"] / tot
        out.append(g)
    if not out:
        return pd.DataFrame()
    t = pd.concat(out, ignore_index=True)
    # all labs: median residual per hour / weekday (grouped-data median, in log10)
    if todres is not None and len(todres):
        md = group_median(todres.rename(columns={"rb": "b"}), ["kind", "cat"], "b")
        md["x_vs_all"] = md["med"] * BIN
        t = t.merge(md[["kind", "cat", "x_vs_all"]].assign(k_sp="__all__"), on=["k_sp", "kind", "cat"], how="left")
    else:
        t["x_vs_all"] = np.nan
    return t


# ---------------------------------------------------------------------------
# Where the results are, by lab: numbers, outcome texts ('<3'), pos / neg (every row, not only rows with a value)
# ---------------------------------------------------------------------------

LOC_NAME = {"number": "a number", "text": "an outcome text", "pos/neg": "pos / neg", "nothing": "nothing"}


def location_tables(loc):
    """Gated tables of where an OMOP's results are (outcomes_sp_year.parquet, every row), or None when they cover
    fewer than MIN_N people. Rows without a lab or a year are left out.
      year   per SP x year x location (number / text / pos/neg / nothing): rows, % of the SP-year's rows, ok
      lab    per SP over its published SP-years (a sum of shown years only), the same
      nat    all labs (all published SP-years); nat_year: all labs per year
      pos    per SP x year (level year), per SP (lab), all labs per year (all_year) and overall (all): pos and neg
             rows, % positive, ok
      texts  per SP (published years): its 3 largest outcome texts, % of its text rows
      oc     per SP (published years) and all labs (k_sp __all__): TEST_OUTCOME class (H / L / N / A / other / NA) as %
             of its rows, ok (also suppressed across the labs, per class: cross_suppress)"""
    if loc is None or loc.empty:
        return None
    d = loc[loc["k_sp"].notna() & loc["year"].notna()].copy()
    if d.empty or not has_people(d["p"], MIN_N):
        return None
    d["year"] = d["year"].astype(int)
    d["cls"] = d["pattern"].map(loc_class)

    def cells(df, keys):
        c = df.groupby(keys, as_index=False)["n"].sum()
        c["p"] = merge_sketch(df, keys).reindex(pd.MultiIndex.from_frame(c[keys]) if len(keys) > 1
                                                 else c[keys[0]]).to_numpy()
        return c

    year = share_cells(cells(d, ["k_sp", "year", "cls"]), ["k_sp", "year"])
    pub_y = year.loc[year["pub"], ["k_sp", "year"]].drop_duplicates()
    dp = d.merge(pub_y, on=["k_sp", "year"])
    lab = share_cells(cells(dp, ["k_sp", "cls"]), ["k_sp"])
    nat = share_cells(cells(dp, ["cls"]), [])
    pn = dp[dp["pos"].notna()].assign(pv=lambda x: np.where(x["pos"] == 1, "pos", "neg"))
    pos = []
    for keys, level in ((["k_sp", "year"], "year"), (["k_sp"], "lab"), (["year"], "all_year"), ([], "all")):
        if pn.empty:
            break
        c = share_cells(cells(pn, keys + ["pv"]), keys)
        for key, g in (c.groupby(keys, sort=False) if keys else [((), c)]):
            key = key if isinstance(key, tuple) else (key,)
            np_, nn = int(g.loc[g["pv"] == "pos", "n"].sum()), int(g.loc[g["pv"] == "neg", "n"].sum())
            pos.append({"k_sp": "__all__", "year": None, **dict(zip(keys, key)), "pos": np_, "neg": nn,
                        "ok": bool(g["pub"].all() and g["ok"].all()), "pct_pos": 100 * np_ / max(np_ + nn, 1),
                        "level": level})
    pos = pd.DataFrame(pos, columns=["k_sp", "year", "pos", "neg", "ok", "pct_pos", "level"])
    nat_year = share_cells(cells(dp, ["year", "cls"]), ["year"]).assign(k_sp="__all__")
    tx = dp[dp["t"].notna()]
    texts = share_cells(cells(tx, ["k_sp", "t"]), ["k_sp"], top=3) if len(tx) else pd.DataFrame(
        columns=["k_sp", "t", "n", "p", "ok", "pct", "pub"])
    if "oc" in dp.columns:
        oc = pd.concat([cross_suppress(share_cells(cells(dp, ["k_sp", "oc"]), ["k_sp"]), "oc"),
                        share_cells(cells(dp, ["oc"]), []).assign(k_sp="__all__")], ignore_index=True)
    else:
        oc = pd.DataFrame(columns=["k_sp", "oc", "n", "p", "ok", "pct", "pub"])
    return {"year": year, "lab": lab, "nat": nat, "nat_year": nat_year, "pos": pos, "texts": texts, "oc": oc}


def number_share(t, keys):
    """Per `keys` group of a location table: its rows, the % of them with a number and whether that share is shown
    (no number cell at all: 0 %, shown when the group is)."""
    g = t.groupby(keys, as_index=False).agg(rows=("n", "sum"), pub=("pub", "first"))
    num = t[t["cls"] == "number"][keys + ["pct", "ok"]]
    g = g.merge(num, on=keys, how="left")
    g["ok"] = g["pub"] & g["ok"].fillna(True).astype(bool)
    g["pct"] = g["pct"].fillna(0.0)
    return g


def location_flags(omop, lt, args):
    """location_shift: an SP's share of rows with a number changes by >= --loc-step between two consecutive published
    years (both shares shown, both years >= --min-cell rows). pos_rate: an SP's % positive is >= --pos-x off national
    (or under 1 / --pos-x of it) in a year with >= --min-cell pos / neg rows; consecutive years of the same sign merged
    into one flag (the shown years' totals). Both need every share they quote to be shown."""
    flags = []
    if lt is None:
        return flags
    y = number_share(lt["year"], ["k_sp", "year"]).sort_values(["k_sp", "year"])
    yt = lt["year"].set_index(["k_sp", "year", "cls"])
    for sp, g in y.groupby("k_sp"):
        for a, b in zip(g.itertuples(), list(g.itertuples())[1:]):
            if b.year != a.year + 1 or not (a.ok and b.ok) or min(a.rows, b.rows) < args.min_cell:
                continue
            d = (b.pct - a.pct) / 100
            if abs(d) < args.loc_step:
                continue
            # the location that took over (or gave way), when both its shares are shown
            other = []
            for cls in LOC_CLASSES[1:]:
                pa, pb = (yt["pct"].get((sp, yr, cls), 0.0) for yr in (a.year, b.year))
                oa, ob = (bool(yt["ok"].get((sp, yr, cls), True)) for yr in (a.year, b.year))
                if oa and ob and abs(pb - pa) >= 100 * args.loc_step / 2:
                    other.append(f"{LOC_NAME[cls]} {pa:.0f}% -> {pb:.0f}%")
            flags.append({"omop": omop, "kind": "location_shift", "k_sp": sp, "rows": int(b.rows), "effect": d,
                          "start": int(b.year) * 12, "end": int(b.year) * 12 + 11,
                          "period": f"{int(a.year)}->{int(b.year)}", "cause": "",
                          "detail": f"results with a number {a.pct:.0f}% -> {b.pct:.0f}% of its rows"
                                    + (f" ({'; '.join(other)})" if other else "")
                                    + ": a reporting change, not a change in values"})
    p = lt["pos"]
    nat = p[p["level"] == "all"]
    if len(nat) and bool(nat["ok"].iloc[0]) and 0 < nat["pct_pos"].iloc[0] < 100:
        rate = nat["pct_pos"].iloc[0] / 100
        py = p[(p["level"] == "year") & p["ok"] & ((p["pos"] + p["neg"]) >= args.min_cell)].copy()
        py["ratio"] = ((py["pos"] + 0.5) / (py["pos"] + py["neg"] + 1)) / rate
        py = py[(py["ratio"] >= args.pos_x) | (py["ratio"] <= 1 / args.pos_x)].sort_values(["k_sp", "year"])
        for sp, g in py.groupby("k_sp"):
            run = []
            for r in list(g.itertuples()) + [None]:
                if r is not None and run and r.year == run[-1].year + 1 and (r.ratio > 1) == (run[-1].ratio > 1):
                    run.append(r)
                    continue
                if run:
                    pos_, n_ = sum(x.pos for x in run), sum(x.pos + x.neg for x in run)
                    ratio = ((pos_ + 0.5) / (n_ + 1)) / rate
                    y0, y1 = int(run[0].year), int(run[-1].year)
                    flags.append({"omop": omop, "kind": "pos_rate", "k_sp": sp, "rows": int(n_),
                                  "effect": math.log10(ratio), "start": y0 * 12, "end": y1 * 12 + 11,
                                  "period": str(y0) if y0 == y1 else f"{y0}..{y1}", "cause": "",
                                  "detail": f"positive in {int(pos_)} of its {int(n_)} pos / neg results "
                                            f"({100 * pos_ / n_:.1f}%); nationally {100 * rate:.1f}%"})
                run = [r] if r is not None else []
    return flags


def location_causes(fdf, lflags):
    """A value flag (step, episode, shift, outliers, ...) of a lab that moved its results between numbers and outcome
    texts / pos-neg in or next to the flagged period gets that as (part of) its likely cause."""
    if not len(fdf) or not lflags:
        return fdf
    moves = {}
    for f in lflags:
        if f["kind"] == "location_shift":
            moves.setdefault(f["k_sp"], []).append((f["start"] // 12, f["period"]))
    if not moves:
        return fdf
    fdf = fdf.copy()
    for i, r in fdf.iterrows():
        if r["kind"] in ("location_shift", "pos_rate", "range", "range_change") or r["k_sp"] not in moves \
                or r["start"] is None or pd.isna(r["start"]):
            continue
        y0, y1 = int(r["start"]) // 12, int(r["end"]) // 12
        hit = [per for y, per in moves[r["k_sp"]] if y0 - 1 <= y <= y1 + 1]
        if hit:
            note = f"the lab moved results between numbers and outcome texts / pos-neg ({', '.join(hit)})"
            fdf.at[i, "cause"] = f"{r['cause']}; {note}" if r["cause"] else note
    return fdf


def has_locations(lt, lflags=()):
    """Worth a page: >= 1% of the rows (all labs) are not numbers, or a location / pos-rate flag fired."""
    if lt is None:
        return False
    n = lt["nat"]
    return bool(lflags) or bool(n.loc[n["cls"] != "number", "n"].sum() >= 0.01 * n["n"].sum())


def write_locations(omop, lt, labels, args):
    """sp_qc_<omop>_locations.tsv: for all labs (overall and per year), per lab (all its shown years) and per lab x
    year, the % of rows with a number, an outcome text, pos / neg or nothing, the % positive, and a lab's main outcome
    texts; per lab and for all labs (all years) the % of rows in each TEST_OUTCOME class (pct_H … pct_NA). Shares only
    (BELOW_THRESHOLD where hidden)."""
    if lt is None:
        return
    p = lt["pos"]
    pos = {(r.level, r.k_sp, None if pd.isna(r.year) else int(r.year)): (round(r.pct_pos, 1) if r.ok else BELOW)
           for r in p.itertuples()}
    tx = lt["texts"]
    main = {k: ", ".join(f"{v} {pc:.0f}%" for v, pc in zip(g["t"], g["pct"])) for k, g in tx[tx["ok"]].groupby("k_sp")} \
        if len(tx) else {}
    ocs = {}
    for k, g in lt["oc"].groupby("k_sp"):
        if bool(g["pub"].all()):
            g = g.set_index("oc")
            ocs[k] = {f"pct_{c}": (0.0 if c not in g.index else round(float(g.at[c, "pct"]), 1)
                                   if bool(g.at[c, "ok"]) else BELOW) for c in OC_CLASSES}
    rows = []
    for t, keys, level in ((lt["nat"].assign(k_sp="__all__"), ["k_sp"], "all"), (lt["nat_year"], ["k_sp", "year"], "all_year"),
                           (lt["lab"], ["k_sp"], "lab"), (lt["year"], ["k_sp", "year"], "year")):
        for key, g in t.groupby(keys, sort=False):
            key = key if isinstance(key, tuple) else (key,)
            if not bool(g["pub"].iloc[0]):
                continue
            k = dict(zip(keys, key))
            yr = int(k["year"]) if "year" in k else None
            g = g.set_index("cls")
            row = {"sp": "all labs" if k["k_sp"] == "__all__" else labels.sp(k["k_sp"]),
                   "year": "all" if yr is None else yr}
            for cls in LOC_CLASSES:
                row["pct_" + cls.replace("/", "")] = (0.0 if cls not in g.index else round(float(g.at[cls, "pct"]), 1)
                                                      if bool(g.at[cls, "ok"]) else BELOW)
            row["pct_positive"] = pos.get(("lab" if level == "lab" else level, k["k_sp"], yr), "")
            row["main_texts"] = main.get(k["k_sp"], "") if level == "lab" else ""
            row |= ocs.get(k["k_sp"], {}) if level in ("lab", "all") else {}
            rows.append({**row, "_o": ["all", "all_year", "lab", "year"].index(level)})
    if not rows:
        return
    out = pd.DataFrame(rows)
    out = out.sort_values(["_o", "sp", "year"], key=lambda c: c.astype(str)).drop(columns="_o")
    if not len(p):
        out = out.drop(columns="pct_positive")
    out = out.astype({c: object for c in out.columns if c.startswith("pct_")}).fillna("")
    publish_tsv(out, f"{args.out / f'sp_qc_{omop}'}_locations.tsv", count_cols=())
    log(f"Wrote {args.out / f'sp_qc_{omop}'}_locations.tsv")


def shown(val, ok, base):
    """A statistic for export: the value where `ok`; BELOW_THRESHOLD where there was something to show (base > 0) but
    it covers too few people; '' where there is nothing."""
    out = pd.Series(val, dtype=object).where(np.asarray(ok, bool), "")
    hidden = ~np.asarray(ok, bool) & (np.asarray(base, float) > 0)
    out[hidden] = BELOW
    return out


def write_outputs(omop, fdf, cy, ranges, args, timing=None):
    stem = args.out / f"sp_qc_{omop}{scale_sfx(args)}"
    publish_tsv(fdf.drop(columns=["k_sp", "start", "end", "show", "rows_show", "rank"]), f"{stem}_flags.tsv")
    c = cy.sort_values(["sp", "year"]).reset_index(drop=True)
    p = c["pub"].to_numpy(bool)
    t = pd.DataFrame({"sp": c["sp"], "year": c["year"].astype(int),
                      "rows": c["n_v"].astype(object).where(p, BELOW)})
    t["x_shift"] = shown(c["shift"].map(fx), p & c["shift"].notna(), p)
    t["above_uln_pct"] = shown((100 * c["above"] / c["n_hi"].where(c["n_hi"] > 0)).round(1), c["ok_above"],
                               p * c["n_hi"])
    t["below_lln_pct"] = shown((100 * c["below"] / c["n_lo"].where(c["n_lo"] > 0)).round(1), c["ok_below"],
                               p * c["n_lo"])
    t["outliers_oe"] = shown(c["oe_out"].round(2), c["ok_out"] & c["oe_out"].notna(), p * c["exp_out"].fillna(0))
    t["qc_fail_pct"] = shown((100 * c["qc_fail"] / c["n_v"].where(c["n_v"] > 0)).round(2), c["ok_qc"], p * c["n_v"])
    t["outcome_mismatch_pct"] = shown((100 * c["oc_mis"] / c["n_v"].where(c["n_v"] > 0)).round(1), c["ok_oc"],
                                      p * c["n_v"])
    t["outcome_pct"] = shown((100 * c["n_ocf"] / c["n_v"].where(c["n_v"] > 0)).round(1), c["ok_ocf"], p * c["n_v"])
    t["outcome_abnormal_pct"] = shown((100 * c["n_oca"] / c["n_v"].where(c["n_v"] > 0)).round(1), c["ok_oca"],
                                      p * c["n_v"])
    t["person_jump_oe"] = shown(c["oe_jump"].round(2), c["ok_jump"] & c["oe_jump"].notna(), p * c["n_j"])
    t["typical_upper_limit"] = shown((10 ** c["lhi_mode"]).round(4), p & c["lhi_mode"].notna(), 0)
    publish_tsv(t, f"{stem}_sp_year.tsv")
    written = [f"{stem}_flags.tsv", f"{stem}_sp_year.tsv"]
    if len(ranges):
        r = ranges.sort_values(["limit", "sex", "age", "rows"], ascending=[False, True, True, False])
        ok = r["rows_ok"].to_numpy(bool)
        out = pd.DataFrame({"limit": r["limit"], "sex": r["sex"], "age": r["age"], "sp": r["sp"],
                            "rows": r["rows"].astype(object).where(ok, BELOW)})
        out["sp_typical"] = shown(r["sp_typical"].round(4), r["sp_typical"].notna(), 1)
        out["sp_share_at_typical"] = shown((100 * r["sp_share_at_typical"]).round(1), r["share_ok"], 1)
        out["national_typical"] = r["national_typical"].round(4)
        out["x_vs_national"] = r["x_vs_national"].map(fx)
        publish_tsv(out, f"{stem}_ranges.tsv")
        written.append(f"{stem}_ranges.tsv")
    if timing is not None and len(timing):
        pos = {c: i for i, c in enumerate(HOUR_ORDER + DOW_ORDER)}
        tt = timing.assign(_o=timing["cat"].map(pos), _all=timing["k_sp"] != "__all__")
        tt = tt.sort_values(["_all", "sp", "kind", "_o"])
        tt = tt.assign(cat=np.where(tt["kind"] == "weekday", tt["cat"].map(DOW_NAME), tt["cat"]))
        tt = pd.DataFrame({"sp": tt["sp"], "kind": tt["kind"], "cat": tt["cat"],
                           "pct_of_rows": shown(tt["pct"].round(1), tt["ok"], tt["n"]),
                           "x_vs_all": shown(tt["x_vs_all"].map(fx), tt["ok"] & tt["x_vs_all"].notna(), 0)})
        publish_tsv(tt, f"{stem}_timing.tsv")
        written.append(f"{stem}_timing.tsv")
    log("Wrote " + ", ".join(written))


def markdown(df, cols):
    lines = ["| " + " | ".join(cols) + " |", "|" + "|".join("---" for _ in cols) + "|"]
    for r in df[cols].itertuples(index=False):
        lines.append("| " + " | ".join(str(x) for x in r) + " |")
    return "\n".join(lines)


def concept_name(omop, table_file=None):
    """The concept's name from the harmonisation table; None when not in it."""
    t = harmonisation_table(table_file)
    hit = t.loc[(t["concept_id"] == str(omop)) & (t["concept_name"] != "NA"), "concept_name"]
    return hit.iloc[0] if len(hit) else None


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser():
    p = argparse.ArgumentParser(description=" ".join(__doc__.strip().splitlines()[2:3]),
                                formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    p.add_argument("--omop", nargs="+", default=THREAD,
                   help="OMOP ids, space- or comma-separated (default: the QC-thread concepts)")
    p.add_argument("--all", action="store_true", help="Every OMOP in the input with >= --min-rows rows")
    p.add_argument("--min-rows", type=int, default=100_000, help="With --all: OMOPs with at least this many rows")
    p.add_argument("--input", type=Path, default=None,
                   help="Engine output (or release) parquet; default: the input recorded in --run-dir, else the most recent run in " + str(ENGINE_DIR) + (f" (now {latest_engine_output()})" if latest_engine_output() else ""))
    p.add_argument("--org-map", type=Path, default=ORG_MAP,
                   help="The engine's org_codes.tsv.gz: fallback SP names when SERVICE_PROVIDER is a real OID (names come "
                        "from the rows' CODING_SYSTEM_MAP)")
    p.add_argument("--harmonisation-table", type=Path, default=None,
                   help="harmonisationTable.tsv for concept names (default: the engine's committed snapshot)")
    add_run_dir_arg(p)
    p.add_argument("--out", type=Path, default=None, help="Report folder (default: <run dir>/sp)")
    p.add_argument("--cache", type=Path, default=None,
                   help="The extracted rows and the aggregates, per OMOP (default: <run dir>/cache)")
    p.add_argument("--force", action="store_true",
                   help="Rebuild these OMOPs' aggregates (not the shared row cache: see --force-rows)")
    p.add_argument("--force-rows", action="store_true",
                   help="Drop and re-extract the whole shared row cache (every OMOP's rows, and the outcome caches; "
                        "both scripts use it): only when the cached rows are wrong, e.g. after a change to the extraction")
    p.add_argument("--scale", choices=["all", "raw", "uln", "lln"], default="all",
                   help="Values as they are, or as multiples of each row's own upper (uln) / lower (lln) reference "
                        "limit (assay differences drop out; rows without that limit are left out). Outputs get _uln / "
                        "_lln in their names; all (default): raw, uln and lln")
    p.add_argument("--fence-k", type=float, default=3.0, help="Tukey fence multiplier (log10) for outliers and jumps")
    p.add_argument("--min-stratum", type=int, default=1000,
                   help="Sex x age bands with fewer rows use the pooled baseline")
    p.add_argument("--shift", type=float, default=1.15,
                   help="Shift / episode: median off by at least this factor (methods differ by 5-10%%, e.g. creatinine)")
    p.add_argument("--step", type=float, default=1.05, help="Step: median change of at least this factor")
    p.add_argument("--step-z", type=float, default=4.0, help="Step: at least this many noise units (monthly MAD)")
    p.add_argument("--min-seg", type=int, default=6, help="Step: months needed on each side")
    p.add_argument("--episode-months", type=int, default=3, help="Episode: consecutive odd months needed")
    p.add_argument("--episode-z", type=float, default=3.0,
                   help="Episode: a month counts as odd only when also this many noise units off (monthly MAD)")
    p.add_argument("--range-margin", type=float, default=1.5, help="Range: SP typical limit off national by this factor")
    p.add_argument("--range-step", type=float, default=1.03, help="Range change: typical upper limit change factor")
    p.add_argument("--oe", type=float, default=3.0, help="Outliers / jumps / QC fails / outcome: observed vs expected")
    p.add_argument("--min-events", type=int, default=10, help="Outliers / jumps / QC fails / outcome: events needed")
    p.add_argument("--outcome-rate", type=float, default=0.1, help="Outcome: share of rows disagreeing with own range")
    p.add_argument("--min-cell", type=int, default=100, help="Rows an SP x year (or SP range) needs to be judged")
    p.add_argument("--min-month", type=int, default=30, help="Rows an SP x month needs in the monthly series")
    p.add_argument("--min-n", type=int, default=5, choices=range(1, SKETCH + 1), metavar=f"1..{SKETCH}",
                   help="Every published number (count, share, statistic, limit, flag) covers at least this many "
                        "people; below: BELOW_THRESHOLD or not shown")
    p.add_argument("--print-rows", type=int, default=15, help="Flags printed per OMOP in the terminal")
    p.add_argument("--extract-batch", type=int, default=40,
                   help="OMOPs extracted per pass over the input (more: fewer passes, more open files)")
    p.add_argument("--skip-done", action="store_true",
                   help="Skip the OMOPs already done (their stamp in --cache/done/) since their rows were "
                        "cached, e.g. after lowering --min-rows; parameters and code changes are not checked")
    p.add_argument("--loc-step", type=float, default=0.3,
                   help="location_shift: the share of a lab's rows with a number changes by at least this (0-1) "
                        "between two consecutive years")
    p.add_argument("--oc-step", type=float, default=0.3,
                   help="outcome_shift: the share of a lab's values with a TEST_OUTCOME changes by at least this (0-1) "
                        "between two consecutive years")
    p.add_argument("--pos-x", type=float, default=2.0,
                   help="pos_rate: a lab's %% positive at least this many times national (or under 1 / this)")
    p.add_argument("--profile", action="store_true",
                   help="Also profile the run (cProfile): the top functions at the end, the raw profile in --cache/profile/ "
                        "(the time per stage is always reported)")
    p.add_argument("--prepare", action="store_true",
                   help="Only fill the row cache (and the SP names) for the selected OMOPs, print them on an "
                        "'OMOPS ...' line and stop (run_qc_all.sh then runs one job per OMOP in parallel)")
    p.add_argument("--memory-limit", default=f"{int(RAM_GB * 0.45)}GB", help="duckdb memory limit (spills beyond it)")
    p.add_argument("--threads", type=int, default=min(8, os.cpu_count() or 1), help="duckdb threads")
    return p


def main():
    args = build_parser().parse_args()
    run = resolve_run_dir(args, {"out": "sp", "cache": "cache"})
    prof = start_profile(args)
    global MIN_N
    MIN_N = privacy.MIN_N = args.min_n  # this module's copy and the gating's (kanta.privacy reads its own)
    args.out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.sql(f"set memory_limit = '{args.memory_limit}'")
    con.sql(f"set threads = {args.threads}")
    con.sql(f"set temp_directory = '{spill_dir(args.cache, 'sp_qc')}'")
    con.sql("set preserve_insertion_order = false")
    try:  # a timestamp with a time zone prints in Finnish time (a plain string is read as it is)
        con.sql("set TimeZone = 'Europe/Helsinki'")
    except duckdb.Error:
        log("duckdb: no time zone support, times as stored")
    if args.input is None:
        raise SystemExit(f"No engine output in {ENGINE_DIR}: pass --input")
    log(f"input: {Path(args.input).resolve()}")
    # --omop 3036481 3009201, or 3036481,3009201 (or both mixed)
    omops = [o.strip() for x in args.omop for o in str(x).split(",") if o.strip()]
    bad = [o for o in omops if not o.isdigit()]
    if bad:
        raise SystemExit(f"--omop: not an OMOP id: {', '.join(bad)}")
    omops = list(dict.fromkeys(omops))  # duplicates once
    if args.all:  # every row counts, as in audit.py (a concept of outcome texts or pos / neg too)
        c = outcome_counts(args, con).groupby("omop", as_index=False)["n"].sum()
        omops = [str(o) for o in c.loc[c["n"] >= args.min_rows].sort_values("n", ascending=False)["omop"]]
    with STAGES("rows (cache check / extraction)"):
        rows = ensure_rows(omops, args, con)
    # where the results are, per OMOP x lab x year (every row): built once here, not by each parallel job
    with STAGES("outcome caches"):
        loc_path = outcome_counts(args, con, by_sp=True)
    if args.prepare:  # the row cache (and the names) only, for run_qc_all.sh's parallel single-OMOP jobs
        oc = outcome_counts(args, con)  # audit.py's "where the results are": built once, not by each job
        n = oc.groupby("omop")["n"].sum()
        # each OMOP's rows (every row), for run_qc_all.sh's ETA: the jobs' run time follows their rows, not their count
        print("OMOP_ROWS " + " ".join(f"{o}:{int(n.get(int(o), 0))}" for o in omops), flush=True)
        print("OMOPS " + " ".join(omops), flush=True)
        if run is not None:  # every job of run_qc_all.sh gets this folder (--run-dir): one input, one folder
            print(f"QC_RUN {run}", flush=True)
        end_profile(prof, args, "sp_qc_prepare")
        return
    with STAGES("names"):
        base_labels = load_labels(args, rows)
    log(f"{len(omops)} OMOP(s): {', '.join(omops)}; out {args.out}")
    scales = ["raw", "uln", "lln"] if args.scale == "all" else [args.scale]
    def one(omop):
        # each OMOP names its labs from the whole input's names plus its own (add_orgs fills gaps): a copy, so that
        # OMOPs run together (--omop a,b,c) are named exactly as each one alone
        labels = copy.deepcopy(base_labels)
        _SHARED.clear()  # the previous OMOP's tables for its scaled runs (left when it stopped early)
        res = {}
        with STAGES("locations (by lab)"):
            lt = location_tables(location_data(omop, loc_path, con))  # where the results are, by lab (every row)
            lflags = location_flags(omop, lt, args)
        # the raw run always comes first: its row counts gate the scaled runs' (rows without that limit), and it
        # carries the ranges and the times; its outputs are written only when asked for
        for sc in ["raw"] + [x for x in scales if x != "raw"]:
            a = argparse.Namespace(**{**vars(args), "scale": sc})
            with STAGES(f"build {sc} (aggregates)"):
                data = build(omop, a, con, rows)
            if data is None:
                continue
            labels.add_orgs(data["orgs"])
            r = data["rng"]
            data["rng"] = r.assign(lhi=np.log10(r["hi_h"].astype(float)), llo=np.log10(r["lo_h"].astype(float)))
            if sc != "raw" and "raw" not in res:
                continue  # no raw run to gate it against: nothing is shown
            if sc == "raw":  # detect's own gate first (cy["pub"]: a lab-year's rows with a value cover >= MIN_N
                # people), so a concept with nothing to publish skips detect: the same end as below, without its cost
                cyr = data["cells"][data["cells"]["year"].notna()]
                if not pub(people(cyr, ["k_sp", "year"], "p_v")).any():
                    log(f"OMOP {omop}: no lab-year with at least {MIN_N} people: nothing to publish, skipped")
                    break
            with STAGES(f"detect {sc} (flags)"):
                fdf, cy, ranges, _, _, _ = detect(omop, data, a, labels,
                                                          res["raw"]["cy"] if sc != "raw" else None)
            if lflags:  # as a likely cause of the value flags around them (every run); the flags themselves: raw
                fdf = location_causes(fdf, lflags)
                if sc == "raw":
                    fdf = pd.concat([fdf, flag_frame(lflags, labels)], ignore_index=True).sort_values(
                        "rank", ascending=False)
            if sc == "raw" and not cy["pub"].any():
                log(f"OMOP {omop}: no lab-year with at least {MIN_N} people: nothing to publish, skipped")
                break
            with STAGES("timing table"):
                timing = timing_table(data, labels) if sc == "raw" else None
            res[sc] = {"cy": cy}
            if sc not in scales:
                continue
            with STAGES("write TSVs"):
                write_outputs(omop, fdf, cy, ranges, a, timing)
            counts = fdf["kind"].value_counts()
            print(f"\nOMOP {omop}{' (' + sc + ')' if len(scales) > 1 else ''}: {len(fdf)} flags" + (
                " (" + ", ".join(f"{k} {counts[k]}" for k in KINDS if k in counts.index) + ")" if len(fdf) else ""))
            if len(fdf):
                print(markdown(fdf.head(args.print_rows), ["kind", "sp", "period", "rows", "effect_x", "detail",
                                                           "cause"]))
        with STAGES("write TSVs"):
            write_locations(omop, lt, labels, args)
        if not any(sc in res for sc in scales):
            if has_locations(lt, lflags):  # no numbers to check (e.g. a pos / neg test): where the results are only
                fdf = flag_frame(lflags, labels)
                publish_tsv(fdf.drop(columns=["k_sp", "start", "end", "show", "rows_show", "rank"]),
                            f"{args.out / f'sp_qc_{omop}'}_flags.tsv")

    failed = []
    for i, omop in enumerate(omops, 1):  # one OMOP's failure (an error, or a refused TSV) is logged and skipped, not the run
        log(f"PROGRESS {i}/{len(omops)} OMOP {omop}")  # for run_qc_all.sh's progress bar
        sfx = scale_sfx(argparse.Namespace(scale=scales[0])) if len(scales) == 1 else ""
        done = done_marker(args.cache, "sp_qc", omop, sfx)
        if args.skip_done:  # the stamp is written last: there, the OMOP is done
            if up_to_date(done, rows / f"omop={omop}"):
                log(f"OMOP {omop}: done already, skipped (--skip-done)")
                log(f"RESULT OMOP {omop} ok")
                continue
        try:
            one(omop)
            mark_done(done)
            log(f"RESULT OMOP {omop} ok")  # run_qc_all.sh's group jobs: how each OMOP ended
        except SystemExit as e:  # stopped on purpose (e.g. a refused TSV): logged, the others go on
            if len(omops) == 1:
                raise
            log(f"OMOP {omop}: skipped: {e}")
            log(f"RESULT OMOP {omop} skipped")
        except Exception:  # an unexpected error: logged with its traceback, the run goes on
            if len(omops) == 1:
                raise
            failed.append(omop)
            log(f"OMOP {omop}: FAILED, skipped:\n{traceback.format_exc()}")
            log(f"RESULT OMOP {omop} failed")
    if failed:
        log(f"{len(failed)} OMOP(s) failed: {', '.join(failed)} (tracebacks above)")
    end_profile(prof, args, "sp_qc_" + (omops[0] if len(omops) == 1 else f"{len(omops)}omops"))

if __name__ == "__main__":
    main()

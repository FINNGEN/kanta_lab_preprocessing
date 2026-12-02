#!/usr/bin/env python3
"""unit_mapping.txt with what each rule does in an engine run: records, people, test names and OMOP IDs it touches.

For a manual review of the global unit rules. Every row of unit_mapping.txt (same order, same OLD_UNIT /
MEASUREMENT_UNIT / SOURCE / NOTES columns), plus:
  n_records, n_people     rows the rule changed in the run, and the distinct people behind them
  n_tests, tests          test names those rows carry: how many, and the top ones as "name share% (people)"
  n_omops, omops          the OMOP IDs the rows end up with (after harmonisation; NA = not in the table, 0 = not
                          approved), top ones as "id name share% (people)"
  share_harmonised        share of the rule's rows with a real OMOP ID (not NA / 0)
A rule with n_records 0 never fired (dead, or its spelling is rarer than the run). The spellings changed by the config
regexes (UNIT_REPLACEMENTS) follow as extra rows with SOURCE "UNIT_REPLACEMENTS", one per (stripped -> cleaned) pair.

Source: the run's <prefix>.parquet alone. Each distinct unit as sent (source::MEASUREMENT_UNIT) goes through the
engine's own unit cleaning (kanta fix_unit.describe_units, with --unit-mapping): OLD_UNIT is the unit after character
stripping, the key unit_mapping.txt matches on, and the step that changed it (unit_map / unit_regex) depends on the
spelling only, so the rows it covers come from a join on that column.

Privacy: totals of fewer than --min-people people are written as BELOW_THRESHOLD, and tests / OMOP IDs with fewer
are left out of the top lists (n_tests / n_omops still count them). Shares are not secondary-suppressed: the output
is for review on the data VM, not for publishing.

  python scripts/units/unit_mapping_review.py                      # latest run in /mnt/disks/data/kanta/engine
  python scripts/units/unit_mapping_review.py --input <run>.parquet --out review.tsv
  python scripts/units/unit_mapping_review.py --test               # 1 in 30 people, quick check
"""
import argparse
import os
import time
from pathlib import Path

import duckdb
import pandas as pd

from kanta import config
from kanta.engine.filters.fix_unit import describe_units

ENGINE_DIR = Path("/mnt/disks/data/kanta/engine")
REPO = Path(__file__).resolve().parents[2]
DATA = REPO / "src/kanta/engine/data"
OMOP = "harmonization_omop::OMOP_ID"
SOURCE_UNIT = "source::MEASUREMENT_UNIT"
try:
    RAM_GB = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1024 ** 3
except (ValueError, OSError):
    RAM_GB = 16


def latest_engine_output(engine_dir=ENGINE_DIR):
    runs = [(d.name[-10:], (d / f"{d.name}.parquet").stat().st_mtime, d / f"{d.name}.parquet")
            for d in engine_dir.glob("*_[0-9][0-9][0-9][0-9]_[0-9][0-9]_[0-9][0-9]") if (d / f"{d.name}.parquet").is_file()]
    return max(runs)[2] if runs else None


ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], formatter_class=argparse.RawDescriptionHelpFormatter,
                             epilog="\n".join(__doc__.splitlines()[2:]))
ap.add_argument("--input", type=Path, default=latest_engine_output(),
                help=f"Engine output parquet (default: the most recent run in {ENGINE_DIR}, now %(default)s)")
ap.add_argument("--unit-mapping", type=Path, default=config.UNIT_MAP_FILE,
                help="unit_mapping.txt to clean the units with and list (default: the installed kanta's, %(default)s; "
                     "use the run's)")
ap.add_argument("--harmonisation-table", type=Path, default=DATA / "harmonisationTable.tsv",
                help="For the OMOP concept names (default: the repo's snapshot)")
ap.add_argument("--out", type=Path, default=None,
                help="Output TSV (default: <run folder>/<prefix>_unit_mapping_review[_test].tsv)")
ap.add_argument("--top", type=int, default=5, help="Tests / OMOP IDs listed per row (default: 5)")
ap.add_argument("--min-people", type=int, default=5, help="Fewest people shown in any count or list entry (default: 5)")
ap.add_argument("--memory-limit", default=f"{int(RAM_GB * 0.5)}GB", help="duckdb memory limit (default: 50%% of RAM)")
ap.add_argument("--threads", type=int, default=min(8, os.cpu_count() or 1), help="duckdb threads (default: min(8, cores))")
ap.add_argument("--tmp", type=Path, default=Path("/mnt/disks/data/kanta/tmp/unit_mapping_review"),
                help="duckdb spill folder (default: %(default)s)")
ap.add_argument("--drop-below-threshold", action="store_true",
                help="Leave out the appended spellings (UNIT_REPLACEMENTS / not in the mapping) of 1 to --min-people - 1 "
                     "people instead of writing BELOW_THRESHOLD, as the run's _unit_lookup.tsv lists only spellings of "
                     ">= --min-people people; unit_mapping.txt rows always stay (their spellings are in the repo)")
ap.add_argument("--test", action="store_true", help="Only 1 in 30 people (hash of FINNGENID); output gets a _test suffix")
args = ap.parse_args()

if args.input is None:
    raise SystemExit(f"No engine run found in {ENGINE_DIR}: pass --input")
for f in (args.input, args.unit_mapping):
    if not f.is_file():
        raise SystemExit(f"missing: {f}")
out = args.out or args.input.with_name(f"{args.input.stem}_unit_mapping_review{'_test' if args.test else ''}.tsv")
args.tmp.mkdir(parents=True, exist_ok=True)

t0 = time.time()
log = lambda msg: print(f"[{time.time() - t0:7.1f}s] {msg}", flush=True)
con = duckdb.connect()
con.sql(f"set temp_directory = '{args.tmp}'")
con.sql("set preserve_insertion_order = false")
con.sql(f"set memory_limit = '{args.memory_limit}'")
con.sql(f"set threads = {args.threads}")
log(f"input {args.input}\n           mapping {args.unit_mapping}")

# every distinct unit as sent, through the engine's unit cleaning; only the spellings unit_map / unit_regex change
config.UNIT_MAP_FILE = args.unit_mapping  # read by reference_data.get_unit_map() on its first call, below
spellings = con.sql(f"""select "{SOURCE_UNIT}" unit, count(*)::bigint n from read_parquet('{args.input}')
                        where "{SOURCE_UNIT}" is not null group by all""").df()
described = describe_units(spellings.unit)
changed = described[described.how.isin(["unit_map", "unit_regex"])]
log(f"{len(spellings):,} distinct units as sent; {len(changed):,} changed by unit_map / unit_regex "
    f"({spellings.n[described.how.isin(['unit_map', 'unit_regex']).values].sum():,} rows)")
con.register("changed", changed[["unit", "how", "stripped", "cleaned"]])

# one row per (rule key, test, OMOP, person) with its record count: the base every count below comes from (two-stage
# distinct: no count(distinct) over the full data)
sample = "where hash(m.FINNGENID) % 30 = 0" if args.test else ""
base = con.sql(f"""
    select c.how err, c.stripped old_unit, c.cleaned new_unit, m.TEST_NAME_ABBREVIATION test,
           coalesce(cast(m."{OMOP}" as varchar), 'NA') omop, m.FINNGENID fid, count(*)::bigint n
    from read_parquet('{args.input}') m
    join changed c on m."{SOURCE_UNIT}" = c.unit
    {sample}
    group by all""").df().rename(columns={"old_unit": "old", "new_unit": "new"})
log(f"{base.n.sum():,} changed rows{' (test sample)' if args.test else ''}; "
    f"{len(base):,} (rule, test, OMOP, person) cells")

key = ["err", "old", "new"]
tot = base.groupby(key).agg(n_records=("n", "sum"), n_people=("fid", "nunique")).reset_index()
harm = base.assign(h=~base.omop.isin(["NA", "0", ""])).query("h").groupby(key).n.sum().rename("n_harm").reset_index()
tot = tot.merge(harm, on=key, how="left").fillna({"n_harm": 0})
tot["share_harmonised"] = (100 * tot.n_harm / tot.n_records).round(1)

names = {}
if args.harmonisation_table.is_file():
    t = pd.read_csv(args.harmonisation_table, sep="\t", dtype=str, keep_default_na=False,
                    usecols=["concept_id", "concept_name"])
    names = dict(zip(t.concept_id, t.concept_name))


def top_list(by: str, label) -> pd.DataFrame:
    """Per rule: how many distinct values of `by`, and the top ones (by records) with >= --min-people people."""
    g = base.groupby(key + [by]).agg(n=("n", "sum"), people=("fid", "nunique")).reset_index()
    g = g.merge(tot[key + ["n_records"]], on=key)
    g["share"] = 100 * g.n / g.n_records
    count = g.groupby(key)[by].size().rename(f"n_{by}s")
    shown = g[g.people >= args.min_people].sort_values(key + ["n"], ascending=[True] * 3 + [False])
    shown = shown.groupby(key).head(args.top)
    shown["txt"] = [f"{label(v)} {s:.1f}% ({p})" for v, s, p in zip(shown[by], shown.share, shown.people)]
    lists = shown.groupby(key).txt.agg("; ".join).rename(f"{by}s")
    return pd.concat([count, lists], axis=1).reset_index()


omop_label = lambda o: f"{o} {names[o][:40]}" if o in names else o
tot = tot.merge(top_list("test", str), on=key, how="left").merge(top_list("omop", omop_label), on=key, how="left")
tot = tot.rename(columns={"tests": "tests", "omops": "omops"})

# unit_mapping.txt rows, in order; rule rows match the changes on (OLD_UNIT, MEASUREMENT_UNIT) with how unit_map
mapping = pd.read_csv(args.unit_mapping, sep="\t", dtype=str, keep_default_na=False)
cols = ["n_records", "n_people", "share_harmonised", "n_tests", "tests", "n_omops", "omops"]
mapped = tot[tot.err == "unit_map"].rename(columns={"old": "OLD_UNIT", "new": "MEASUREMENT_UNIT"})
review = mapping.merge(mapped[["OLD_UNIT", "MEASUREMENT_UNIT"] + cols], on=["OLD_UNIT", "MEASUREMENT_UNIT"], how="left")
orphans = mapped[~mapped.set_index(["OLD_UNIT", "MEASUREMENT_UNIT"]).index.isin(
    mapping.set_index(["OLD_UNIT", "MEASUREMENT_UNIT"]).index)]
if len(orphans):
    log(f"WARNING: {len(orphans)} unit_map changes match no row of {args.unit_mapping.name} (a different mapping file "
        "than the run's?): appended with SOURCE 'unit_map, not in this file'")
regex = tot[tot.err == "unit_regex"].sort_values("n_records", ascending=False).rename(
    columns={"old": "OLD_UNIT", "new": "MEASUREMENT_UNIT"})
extra = pd.concat([orphans.assign(SOURCE="unit_map, not in this file", NOTES=""),
                   regex.assign(SOURCE="UNIT_REPLACEMENTS", NOTES="")])
review = pd.concat([review, extra[mapping.columns.tolist() + cols]], ignore_index=True)

# privacy: totals under --min-people -> BELOW_THRESHOLD (records, people, share and counts of that row)
review[["n_records", "n_people", "n_tests", "n_omops"]] = review[["n_records", "n_people", "n_tests", "n_omops"]].fillna(0)
low = (review.n_people > 0) & (review.n_people < args.min_people)
for c in ["n_records", "n_people", "n_tests", "n_omops"]:
    review[c] = review[c].astype(int).astype(str)
review["share_harmonised"] = review.share_harmonised.map(lambda x: "" if pd.isna(x) else f"{x:.1f}")
review.loc[low, ["n_records", "n_people", "share_harmonised", "n_tests", "n_omops"]] = "BELOW_THRESHOLD"
review[["tests", "omops"]] = review[["tests", "omops"]].fillna("")
# the mapping rows' spellings are public (unit_mapping.txt): only appended spellings under the threshold are dropped
drop = low & (review.index >= len(mapping)) if args.drop_below_threshold else low & False
review[~drop].to_csv(out, sep="\t", index=False)

n_rules = len(mapping)
fired = (review.iloc[:n_rules].n_records != "0").sum()
log(f"{n_rules} rules in {args.unit_mapping.name}: {fired} fired, {n_rules - fired} with no row in this run; "
    f"{len(regex)} UNIT_REPLACEMENTS spellings; {int(low.sum())} rows BELOW_THRESHOLD"
    f"{f' ({int(drop.sum())} appended ones left out)' if args.drop_below_threshold else ''}")
low_h = review.iloc[:n_rules]
low_h = low_h[(low_h.share_harmonised != "") & (low_h.share_harmonised != "BELOW_THRESHOLD")]
low_h = low_h[low_h.share_harmonised.astype(float) < 50]
log(f"rules whose rows end up mostly unharmonised (< 50%): {len(low_h)}")
log(f"wrote {out}")

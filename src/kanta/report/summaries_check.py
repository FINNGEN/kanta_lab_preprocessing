#!/usr/bin/env python3
"""Independent privacy check of the summary tables (kanta.report.summaries), recomputed from the engine run with its
own code, not from the masking in summaries.py. kanta.report.summaries runs it at the end and fails when it finds a
problem, so no table leaves unchecked. Prints only counts of table rows and test x unit groups, never people.

  1. no people count (any n_subjects* column of any table) of --min-subjects or fewer
  2. summaryReference: each published side's n_records_<side> and n_subjects_<side> match a recount from the run
  3. back-calculation: for summaryOutcomes and summaryPosNeg, and for each side of summaryReference on its own, the
     people with a record of a test x unit that is not in a published category (summaryTest minus the published rows)
     are 0 or more than --min-subjects, for every test x unit with a published category
  4. every test x unit of summaryOutcomes, summaryPosNeg and summaryReference is in summaryTest
  5. with --old: the published summaryReference vs the new one (rows, sides, rows in only one; a report, not a check)

The run is read once into a slim table (test, unit, bin, hashed person, outcome, pos/neg reading, has a low / high
limit) in an on-disk database in --out-cache, deleted at the end. --test checks the _test tables on the same people as
summaries --test (FINNGENID hashing to 0 in --test-every).

Usage
-----
  python -m kanta.report.summaries_check [--input RUN.parquet] [--summaries DIR] [--old summaryReference.tsv] [--test]
"""
import argparse
import csv
import os
import time
from pathlib import Path

import duckdb
import pandas as pd

from kanta import config
from kanta.runs import RAM_GB, latest_engine_output

TABLES = ('Test', 'UnitSource', 'ValuesSource', 'Values', 'Outcomes', 'PosNeg', 'Reference')
SIDES = ('low', 'high')


def posneg_lookup(path=None):
    """summaryPosNeg's pos/neg reading, the same on every test: free text -> "0" / "1", from the reviewed pos/neg table
    (config.POS_TEXT_MAP_FILE). The any-test entries ("*", as the engine uses them), plus every test-specific text whose
    decisions agree on every OMOP_ID it has one for (an entry with a 0/1 value, or marked DECIDED; undecided entries
    without a value don't count). A text with an any-test entry keeps it; one with disagreeing decisions (or that all
    say NA, e.g. "+/-") is left out. Returns (lookup with columns pn_text, pn_val; counts for the log)."""
    omop, text, val = "harmonization_omop::OMOP_ID", "MEASUREMENT_FREE_TEXT", "extracted::IS_POS"
    t = pd.read_csv(path or config.POS_TEXT_MAP_FILE, sep="\t", usecols=[omop, text, val, "DECIDED"], dtype=str,
                    keep_default_na=False, quoting=csv.QUOTE_NONE)
    any_test = t[(t[omop] == config.POS_TEXT_ANY_TEST) & t[val].isin(["0", "1"])].drop_duplicates(text)
    spec = t[(t[omop] != config.POS_TEXT_ANY_TEST) & (t[val].isin(["0", "1"]) | (t["DECIDED"] == "1"))]
    votes = spec.groupby(text)[val].agg(lambda v: "/".join(sorted(set(v))))
    agreed = votes[votes.isin(["0", "1"]) & ~votes.index.isin(any_test[text])]
    lookup = pd.DataFrame({"pn_text": [*any_test[text], *agreed.index], "pn_val": [*any_test[val], *agreed]})
    counts = {"texts_any_test": len(any_test), "texts_test_specific_agreed": len(agreed),
              "texts_test_specific_disagree": int(votes.str.contains("/").sum()),
              "texts_test_specific_all_na": int((votes == "NA").sum())}
    return lookup, counts


def check(input_file, summaries_dir, out_cache, min_subjects=5, adult_age=18, test=False, test_every=30, old=None,
          memory_limit=None, threads=None, log=print) -> int:
    """Run the checks on the tables in summaries_dir; print the results; return the number of problems (0: fine)."""
    sfx = '_test' if test else ''
    out_cache = Path(out_cache)
    out_cache.mkdir(parents=True, exist_ok=True)
    db = out_cache / f"check{sfx}.duckdb"   # on disk: the slim copy of the run doesn't have to fit in memory
    db.unlink(missing_ok=True)
    con = duckdb.connect(str(db))
    con.sql(f"set temp_directory = '{out_cache / 'duckdb'}'")
    con.sql(f"set memory_limit = '{memory_limit or f'{int(RAM_GB * 0.5)}GB'}'")
    con.sql(f"set threads = {threads or min(8, os.cpu_count() or 1)}")
    con.sql("set preserve_insertion_order = false")
    try:
        return _check(con, Path(input_file), Path(summaries_dir), sfx, min_subjects, adult_age, test_every, old, log)
    finally:
        con.close()
        db.unlink(missing_ok=True)
        Path(f"{db}.wal").unlink(missing_ok=True)


def _check(con, input_file, summaries_dir, sfx, m, adult_age, test_every, old, log):
    tables = {t: summaries_dir / f"summary{t}{sfx}.tsv" for t in TABLES}
    rd = lambda p: f"read_csv('{p}', delim = '\\t', header = true, all_varchar = true)"  # noqa: E731
    problems = 0

    def report(label, n):
        nonlocal problems
        problems += n
        log(f"  {label}: {n}")

    # 1. no small people counts, in any table
    log("1. people counts of {} or fewer".format(m))
    for name, path in tables.items():
        cols = [c for c in con.sql(f"select * from {rd(path)} limit 0").columns if c.startswith('n_subjects')]
        if cols:
            small = ' or '.join(f"try_cast({c} as bigint) <= {m}" for c in cols)
            report(f"{path.name} rows", con.sql(f"select count(*) from {rd(path)} where {small}").fetchone()[0])

    # the run, slim: its own reading of the columns (engine or release spelling)
    desc = {r[0] for r in con.sql(f"describe select * from read_parquet('{input_file}')").fetchall()}

    def pick(*names):
        found = next((n for n in names if n in desc), None)
        if found is None:
            raise SystemExit(f"{input_file}: missing column {' / '.join(names)}")
        return f'"{found}"'
    F, T = pick('FINNGENID'), pick('TEST_NAME_ABBREVIATION', 'TEST_NAME')
    U = pick('cleaned-post-inj::MEASUREMENT_UNIT', 'MEASUREMENT_UNIT_POST_INJ')
    txt = lambda c: f"nullif(nullif(trim(cast({c} as varchar)), ''), 'NA')"  # noqa: E731
    num = lambda c: f"try_cast(replace({txt(c)}, ',', '.') as double)"  # noqa: E731
    age = num(pick('EVENT_AGE'))
    sex = (f"case lower({txt(pick('SEX'))}) when 'male' then 'Male' when 'm' then 'Male' when 'female' then 'Female' "
           f"when 'f' then 'Female' end")
    low = num(pick('REFERENCE_RANGE_LOWER_VALUE', 'REFERENCE_RANGE_LOW_VALUE'))
    high = num(pick('REFERENCE_RANGE_UPPER_VALUE', 'REFERENCE_RANGE_HIGH_VALUE'))
    # summaryPosNeg's reading: pos/neg from posneg_lookup() first (also next to a number), else with no number "<x" / ">x"
    con.register('pn_df', posneg_lookup()[0])
    con.sql("create table pn_lookup as select * from pn_df")
    otext = txt(pick('extracted::TEST_OUTCOME_TEXT', 'TEST_OUTCOME_TEXT_EXTRACTED'))
    no_value = f"{num(pick('MEASUREMENT_VALUE', 'MEASUREMENT_VALUE_CLEANED'))} is null"
    posneg = (f"case when pn_val = '1' then 'POS' when pn_val = '0' then 'NEG' "
              f"when {no_value} and {otext} like '<%' then 'BELOW' when {no_value} and {otext} like '>%' then 'ABOVE' end")
    where = f"{txt(F)} is not null" + (f" and hash({F}) % {test_every} = 0" if sfx else "")
    con.sql(f"""create table r as
        select coalesce(trim(cast({T} as varchar)), '') t, coalesce({txt(U)}, '') u,
               (case when {age} < {adult_age} then 'Minor' when {age} >= {adult_age} then 'Adult' end) || '-' || {sex} b,
               hash({txt(F)}) f, {txt(pick('TEST_OUTCOME'))} outcome, {posneg} posneg,
               {low} is not null has_low, {high} is not null has_high
        from read_parquet('{input_file}') left join pn_lookup on cast({pick('MEASUREMENT_FREE_TEXT')} as varchar) = pn_text
        where {where}""")
    log(f"   ({con.sql('select count(*) from r').fetchone()[0]:,} rows of the run read)")
    key = lambda cat: (f"coalesce(TEST_NAME, '') t, coalesce(MEASUREMENT_UNIT, '') u, {cat} c")  # noqa: E731
    con.sql(f"create table ref as select {key('DEMOGRAPHICS_BIN')}, * from {rd(tables['Reference'])}")
    con.sql(f"create table outc as select {key('TEST_OUTCOME')}, * from {rd(tables['Outcomes'])}")
    con.sql(f"create table pn as select {key('POS_NEG')}, * from {rd(tables['PosNeg'])}")
    con.sql(f"create table tst as select coalesce(TEST_NAME, '') t, coalesce(MEASUREMENT_UNIT, '') u from {rd(tables['Test'])}")

    # 2. summaryReference counts against a recount (two-stage: bin x person, then bin)
    log("2. summaryReference sides whose counts differ from a recount of the run")
    con.sql("""create table recount as
        with p as (select t, u, b, f, count(*) filter (where has_low) n_low, count(*) filter (where has_high) n_high
                   from r where b is not null and (has_low or has_high) group by all)
        select t, u, b c, sum(n_low) recs_low, count(*) filter (where n_low > 0) people_low,
                          sum(n_high) recs_high, count(*) filter (where n_high > 0) people_high from p group by all""")
    for side in SIDES:
        report(side, con.sql(f"""
            select count(*) from ref left join recount using (t, u, c) where n_subjects_{side} is not null
            and (recs_{side} is null or n_records_{side}::bigint <> recs_{side}
                 or n_subjects_{side}::bigint <> people_{side})""").fetchone()[0])

    # 3. back-calculation against summaryTest: people in records outside the published categories, per test x unit
    log(f"3. test x unit groups whose records outside the published rows are 1-{m} people")
    sets = [("summaryOutcomes", "outc", "true", "outcome"), ("summaryPosNeg", "pn", "true", "posneg")] + \
           [(f"summaryReference {side}", "ref", f"n_subjects_{side} is not null", f"case when has_{side} then b end")
            for side in SIDES]
    for label, table, published, cat in sets:
        con.sql(f"""create or replace table leftover as
            with pub as (select t, u, c from {table} where {published}),
                 p as (select r.t, r.u, r.f, bool_or(pub.c is null) out_
                       from (select t, u, f, {cat} c from r) r semi join (select distinct t, u from pub) g using (t, u)
                       left join pub on r.t = pub.t and r.u = pub.u and r.c = pub.c
                       group by all)
            select t, u, count(*) filter (where out_) people from p group by all""")
        n_groups = con.sql("select count(*) from leftover").fetchone()[0]
        report(f"{label} ({n_groups:,} groups)",
               con.sql(f"select count(*) from leftover where people between 1 and {m}").fetchone()[0])

    # 4. every published pair is in summaryTest
    log("4. test x unit groups not in summaryTest")
    for label, table in (("summaryOutcomes", "outc"), ("summaryPosNeg", "pn"), ("summaryReference", "ref")):
        report(label, con.sql(f"select count(*) from (select distinct t, u from {table}) anti join tst using (t, u)").fetchone()[0])

    # 5. old vs new summaryReference (table rows and sides; a report)
    if old and Path(old).exists():
        con.sql(f"create table old as select {key('DEMOGRAPHICS_BIN')}, * from {rd(old)}")
        stat = "MEAN" if "REFERENCE_RANGE_LOW_MEAN" in con.sql("select * from old limit 0").columns else "MEDIAN"
        log(f"5. summaryReference: {old} -> new")
        log(con.sql(f"""
            select 'rows' what, (select count(*) from old) old_, (select count(*) from ref) new_
            union all select 'low side published', (select count(*) from old where REFERENCE_RANGE_LOW_{stat} is not null),
                             (select count(*) from ref where REFERENCE_RANGE_LOW_MEDIAN is not null)
            union all select 'high side published', (select count(*) from old where REFERENCE_RANGE_HIGH_{stat} is not null),
                             (select count(*) from ref where REFERENCE_RANGE_HIGH_MEDIAN is not null)
            union all select 'rows only in this one', (select count(*) from old anti join ref using (t, u, c)),
                             (select count(*) from ref anti join old using (t, u, c))
            union all select 'test x unit groups', (select count(distinct (t, u)) from old),
                             (select count(distinct (t, u)) from ref)""").fetchdf().to_string(index=False))
    log("Privacy check: " + ("OK, no problems" if problems == 0 else f"{problems} PROBLEM(S)"))
    return problems


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], formatter_class=argparse.RawDescriptionHelpFormatter,
                                 epilog="\n".join(__doc__.splitlines()[2:]))
    ap.add_argument('--input', type=Path, default=latest_engine_output(),
                    help="Engine output parquet (default: the most recent run, now %(default)s)")
    ap.add_argument('--summaries', type=Path, default=config.DATA_ROOT / 'javier_counts',
                    help="Folder with the summary tables (default: %(default)s)")
    ap.add_argument('--out-cache', type=Path, default=config.TMP_ROOT / 'summaries',
                    help="Where the slim copy of the run goes while checking (default: %(default)s)")
    ap.add_argument('--old', type=Path, default=None, help="A summaryReference to compare the new one with (report only)")
    ap.add_argument('--min-subjects', type=int, default=5)
    ap.add_argument('--adult-age', type=float, default=18)
    ap.add_argument('--test', action='store_true', help="Check the _test tables of summaries --test")
    ap.add_argument('--test-every', type=int, default=30)
    args = ap.parse_args()
    if args.input is None:
        raise SystemExit("No engine run found: pass --input")
    t0 = time.time()
    problems = check(args.input, args.summaries, args.out_cache, args.min_subjects, args.adult_age, args.test,
                     args.test_every, args.old, log=lambda msg: print(f"[{time.time() - t0:7.1f}s] {msg}", flush=True))
    raise SystemExit(1 if problems else 0)


if __name__ == "__main__":
    main()

"""Independent privacy check of the summary tables (kanta.report.summaries), recomputed from the engine run with its
own code, not from the masking in summaries.py. kanta.report.summaries runs it at the end and fails when it finds a
problem, so no table leaves unchecked. Prints only counts of table rows and test x unit groups, never people.

  1. no people count (any n_subjects* column of any table) of MIN_N (kanta.privacy) or fewer
  2. back-calculation: for summaryOutcomes and summaryPosNeg, and for each side of summaryReference on its own, the
     people with a record of a test x unit that is not in a published category (summaryTest minus the published rows)
     are 0 or more than MIN_N, for every test x unit with a published category

The run is read once into a slim table (test, unit, bin, hashed person, outcome, pos/neg reading, has a low / high
limit) in an on-disk database in out_cache, deleted at the end. test=True checks the _test tables on the same people as
summaries --test (FINNGENID hashing to 0 in test_every).
"""
from pathlib import Path

from kanta import config
from kanta import runs
from kanta.privacy import MIN_N
from kanta.runs import duckdb_connect

TABLES = ('Test', 'UnitSource', 'ValuesSource', 'Values', 'Outcomes', 'PosNeg', 'Reference')
SIDES = ('low', 'high')
# summaryPosNeg's pos/neg reading, the same on every test and the engine's own: the texts with a value of the reviewed
# pos/neg table (columns pn_text, pn_val "0" / "1")
POSNEG_LOOKUP = f"""select MEASUREMENT_FREE_TEXT as pn_text, "extracted::IS_POS" as pn_val
    from read_csv('{config.POS_TEXT_MAP_FILE}', delim = '\\t', header = true, all_varchar = true, quote = '', escape = '',
                  nullstr = '') where "extracted::IS_POS" in ('0', '1')"""


def check(input_file, summaries_dir, out_cache, adult_age=18, test=False, test_every=30, memory_limit=None,
          threads=None, log=print) -> int:
    """Run the checks on the tables in summaries_dir; print the results; return the number of problems (0: fine)."""
    sfx = '_test' if test else ''
    out_cache = Path(out_cache)
    out_cache.mkdir(parents=True, exist_ok=True)
    db = out_cache / f"check{sfx}.duckdb"   # on disk: the slim copy of the run doesn't have to fit in memory
    db.unlink(missing_ok=True)
    con = duckdb_connect(memory_limit or runs.memory_limit(), threads or runs.default_threads(), out_cache / 'duckdb', db=db)
    try:
        return _check(con, Path(input_file), Path(summaries_dir), sfx, adult_age, test_every, log)
    finally:
        con.close()
        db.unlink(missing_ok=True)
        Path(f"{db}.wal").unlink(missing_ok=True)


def _check(con, input_file, summaries_dir, sfx, adult_age, test_every, log):
    tables = {t: summaries_dir / f"summary{t}{sfx}.tsv" for t in TABLES}
    rd = lambda p: f"read_csv('{p}', delim = '\\t', header = true, all_varchar = true)"  # noqa: E731
    problems = 0

    def report(label, n):
        nonlocal problems
        problems += n
        log(f"  {label}: {n}")

    # 1. no small people counts, in any table
    log(f"1. people counts of {MIN_N} or fewer")
    for name, path in tables.items():
        cols = [c for c in con.sql(f"select * from {rd(path)} limit 0").columns if c.startswith('n_subjects')]
        if cols:
            small = ' or '.join(f"try_cast({c} as bigint) <= {MIN_N}" for c in cols)
            report(f"{path.name} rows", con.sql(f"select count(*) from {rd(path)} where {small}").fetchone()[0])

    # the run, slim: its own reading of the columns (engine or release spelling)
    desc = {r[0] for r in con.sql(f"describe select * from read_parquet('{input_file}')").fetchall()}

    def pick(engine_col):
        found = runs.input_column(desc, engine_col)
        if found is None:
            raise SystemExit(f"{input_file}: missing column {engine_col}")
        return f'"{found}"'
    F, T = pick('FINNGENID'), pick('TEST_NAME_ABBREVIATION')
    U = pick('cleaned-post-inj::MEASUREMENT_UNIT')
    txt = lambda c: f"nullif(nullif(trim(cast({c} as varchar)), ''), 'NA')"  # noqa: E731
    num = lambda c: f"try_cast(replace({txt(c)}, ',', '.') as double)"  # noqa: E731
    age = num(pick('EVENT_AGE'))
    sex = (f"case lower({txt(pick('SEX'))}) when 'male' then 'Male' when 'm' then 'Male' when 'female' then 'Female' "
           f"when 'f' then 'Female' end")
    low = num(pick('REFERENCE_RANGE_LOWER_VALUE'))
    high = num(pick('REFERENCE_RANGE_UPPER_VALUE'))
    # summaryPosNeg's reading: pos/neg from the pos/neg table first (also next to a number), else with no number "<x" / ">x"
    con.sql(f"create table pn_lookup as {POSNEG_LOOKUP}")
    otext = txt(pick('extracted::TEST_OUTCOME_TEXT'))
    no_value = f"{num(pick('MEASUREMENT_VALUE'))} is null"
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

    # 2. back-calculation against summaryTest: people in records outside the published categories, per test x unit
    log(f"2. test x unit groups whose records outside the published rows are 1-{MIN_N} people")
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
               con.sql(f"select count(*) from leftover where people between 1 and {MIN_N}").fetchone()[0])

    log("Privacy check: " + ("OK, no problems" if problems == 0 else f"{problems} PROBLEM(S)"))
    return problems


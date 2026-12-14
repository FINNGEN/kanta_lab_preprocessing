#!/usr/bin/env python3
"""Per test name x unit summary tables (port of summaries.R), safe to share: every row has more than --min-subjects people.

MEASUREMENT_UNIT is the unit right after the primary injection step (cleaned-post-inj::MEASUREMENT_UNIT, release
spelling MEASUREMENT_UNIT_POST_INJ), so the input must be the engine's main output (or a release built with that
column). Missing values are written as '' in every table.

  [out] summaryTest          TEST_NAME, MEASUREMENT_UNIT, n_records, n_subjects
  [out] summaryUnitSource    ... unit_source (Source, Extracted from the free text, PrimaryInjection; rows with a post-injection unit)
  [out] summaryValuesSource  ... value_source (Source, Extracted, QCOut; rows with a value)
  [out] summaryValues        TEST_NAME, MEASUREMENT_UNIT, n_subjects, n_records (both per decile: total // 10),
                             decile (0.1 .. 0.9), decile_MEASUREMENT_VALUE (smallest value with >= decile of the records
                             at or below it); only test x unit combos with n_subjects // 10 > --min-subjects
  [out] summaryOutcomes      TEST_NAME, MEASUREMENT_UNIT, TEST_OUTCOME, n_TEST_OUTCOME, n_subjects
  [out] summaryReference     TEST_NAME, MEASUREMENT_UNIT, DEMOGRAPHICS_BIN (Adult-Male, Adult-Female, Minor-Male,
                             Minor-Female; minor = age < --adult-age), REFERENCE_RANGE_LOW_MEAN, REFERENCE_RANGE_HIGH_MEAN
                             (means over the records with that limit; blank unless more than --min-subjects people
                             have it and it is on >= --min-limit-share of the records; bins with neither mean are
                             dropped), n_records (with any limit), n_subjects

  [cache] value_counts       TEST_NAME x unit x value -> records, for the deciles (row-level detail: not for export)

summaryOutcomes and summaryReference are masked against back-calculation: per test x unit, the records left out of
the published rows (no outcome / no range or no age-sex, or a category with too few people) can be computed as
summaryTest's n_records minus the published ones, so they must cover nobody or more than --min-subjects people. Where
they don't, the smallest published category is dropped too, until they do (secondary suppression). The two source
tables are not masked: their leftover only says how records were processed (unit or value source), nothing about
the people.

People are counted in two plain group-bys (key x person, then key), which spill to disk, instead of count(distinct).
Each file is rebuilt when missing, older than the input, or with --force; --test uses everyone whose FINNGENID hashes to
1 in --test-every (default 30, ~10M of 276M rows), the same rows in every table (_test names).

Usage
-----
  python -m kanta.report.summaries [--input <engine_output>.parquet] [--test]

--input defaults to the most recent engine run in $KANTA_DATA_ROOT/engine (latest date in the folder name;
KANTA_DATA_ROOT: see kanta.config).
"""
import argparse, os, time
from pathlib import Path
import duckdb
from kanta import config
from kanta.runs import RAM_GB, latest_engine_output

# short name -> (engine output column, release column)
COLUMNS = {
    'f': ('FINNGENID', 'FINNGENID'), 'test_name': ('TEST_NAME_ABBREVIATION', 'TEST_NAME'),
    'unit_post_inj': ('cleaned-post-inj::MEASUREMENT_UNIT', 'MEASUREMENT_UNIT_POST_INJ'),
    'unit_pre_inj': ('cleaned-pre-inj::MEASUREMENT_UNIT', 'MEASUREMENT_UNIT_PRE_INJ'),
    'unit_extracted': ('IS_UNIT_EXTRACTED', 'IS_UNIT_EXTRACTED'),
    'v': ('MEASUREMENT_VALUE', 'MEASUREMENT_VALUE_CLEANED'), 'v_extracted': ('IS_VALUE_EXTRACTED', 'IS_VALUE_EXTRACTED'),
    'qc_pass': ('QC_PASS', 'QC_PASS'), 'outcome': ('TEST_OUTCOME', 'TEST_OUTCOME'),
    'sex': ('SEX', 'SEX'), 'age': ('EVENT_AGE', 'EVENT_AGE'),
    'ref_low': ('REFERENCE_RANGE_LOWER_VALUE', 'REFERENCE_RANGE_LOW_VALUE'),
    'ref_high': ('REFERENCE_RANGE_UPPER_VALUE', 'REFERENCE_RANGE_HIGH_VALUE'),
}
TABLES = ('Test', 'UnitSource', 'ValuesSource', 'Values', 'Outcomes', 'Reference')
ENGINE_DIR = config.ENGINE_RUNS_DIR


ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
ap.add_argument('--input', type=Path, default=latest_engine_output(),
                help="Engine output parquet (needs the post-injection unit) "
                     f"(default: the most recent run in {ENGINE_DIR}, now %(default)s)")
ap.add_argument('--out', type=Path, default=config.DATA_ROOT / 'javier_counts',
                help=f"Exportable summary tables (default: {config.DATA_ROOT / 'javier_counts'})")
ap.add_argument('--out-cache', type=Path, default=config.TMP_ROOT / 'summaries',
                help="Row-level and intermediate files, not for export; duckdb spills to <out-cache>/duckdb "
                     f"(default: {config.TMP_ROOT / 'summaries'})")
ap.add_argument('--min-subjects', type=int, default=5, help="Keep only rows with more than this many people (default: 5)")
ap.add_argument('--min-limit-share', type=float, default=0.1,
                help="summaryReference: publish a limit's mean only if that limit is on at least this share of the "
                     "bin's records with a limit (default: 0.1)")
ap.add_argument('--adult-age', type=float, default=18, help="Age from which a record is Adult rather than Minor (default: 18)")
ap.add_argument('--force', action='store_true', help="Rebuild every file")
ap.add_argument('--memory-limit', default=f"{int(RAM_GB * 0.5)}GB",
                help=f"duckdb memory limit; it spills beyond it (default: 50%% of RAM, here {int(RAM_GB * 0.5)}GB)")
ap.add_argument('--threads', type=int, default=min(8, os.cpu_count() or 1), help="duckdb threads (default: min(8, cores))")
ap.add_argument('--test', action='store_true', help="Build from a fixed sample of people (see --test-every); names get a _test suffix")
ap.add_argument('--test-every', type=int, default=30, help="--test keeps 1 in this many people (default: 30)")
args = ap.parse_args()
if args.input is None:
    raise SystemExit(f"No engine run found in {ENGINE_DIR}: pass --input")
args.out.mkdir(parents=True, exist_ok=True)
TMP = args.out_cache / 'duckdb'
TMP.mkdir(parents=True, exist_ok=True)
t0 = time.time()
log = lambda msg: print(f"[{time.time() - t0:7.1f}s] {msg}", flush=True)

con = duckdb.connect()
con.sql(f"set temp_directory = '{TMP}'")
con.sql("set preserve_insertion_order = false")
con.sql(f"set memory_limit = '{args.memory_limit}'")
con.sql(f"set threads = {args.threads}")
log(f"duckdb: memory limit {args.memory_limit} (machine has {RAM_GB:.0f}GB), {args.threads} threads, spilling to {TMP}")
log(f"summary tables -> {args.out}; row-level files -> {args.out_cache}")

sfx = '_test' if args.test else ''
F = {name: args.out / f"summary{name}{sfx}.tsv" for name in TABLES}
VC = args.out_cache / f"value_counts{sfx}.parquet"
RAW = {name: args.out_cache / f"summary{name}_unmasked{sfx}.tsv" for name in ('Outcomes', 'Reference')}  # not for export
TSV = "format csv, delimiter '\t', header true, nullstr ''"


def stale(out, deps):
    return args.force or not out.exists() or any(out.stat().st_mtime < d.stat().st_mtime for d in deps)


def build(out, deps, sql, options='format parquet'):
    """Write `sql` to `out` unless it is newer than all `deps`."""
    if not stale(out, deps):
        log(f"Cached {out.name}")
        return
    part = out.with_name(out.name + '.part')
    part.unlink(missing_ok=True)
    con.sql(f"copy ({sql}) to '{part}' ({options})")
    os.replace(part, out)
    log(f"Built {out.name}")


# --- Input columns (engine or release spelling), cleaned: "NA"/'' -> null
desc = {r[0] for r in con.sql(f"describe select * from read_parquet('{args.input}')").fetchall()}


def col(name):
    c = next((c for c in COLUMNS[name] if c in desc), None)
    if c is None:
        raise SystemExit(f"{args.input}: missing column {' / '.join(COLUMNS[name])}")
    return f'"{c}"'


# --test: whole people, so every table sees the same rows (a plain limit picks different rows on each pass)
src = f"(select * from read_parquet('{args.input}')" + (f" where hash({col('f')}) % {args.test_every} = 0)" if args.test else ')')
s = lambda name: f"nullif(nullif(trim(cast({col(name)} as varchar)), ''), 'NA')"
num = lambda name: f"try_cast(replace({s(name)}, ',', '.') as double)"
flag = lambda name: f"coalesce(lower({s(name)}) in ('1', 'true'), false)"

# TEST_NAME keeps a literal "NA" (an unmapped name is not missing data)
test = f"trim(cast({col('test_name')} as varchar))"
unit = s('unit_post_inj')
person = f"hash({s('f')})"
v = num('v')
unit_source = f"""case when {unit} is null then null
                       when {unit} is distinct from {s('unit_pre_inj')} then 'PrimaryInjection'
                       when {flag('unit_extracted')} then 'Extracted'
                       else 'Source' end"""
value_source = f"""case when {v} is null then null when try_cast({s('qc_pass')} as tinyint) = 0 then 'QCOut'
                        when {flag('v_extracted')} then 'Extracted' else 'Source' end"""
sex = f"case lower({s('sex')}) when 'male' then 'Male' when 'm' then 'Male' when 'female' then 'Female' when 'f' then 'Female' end"
demo = f"(case when {num('age')} < {args.adult_age} then 'Minor' when {num('age')} >= {args.adult_age} then 'Adult' end) || '-' || {sex}"


def counts(keys, where='true', n_name='n_records'):
    """n_records and n_subjects per `keys` ({output name: expression}), people counted as key x person -> key."""
    names = ', '.join(keys)
    return f"""
    with tf as (select {', '.join(f'{e} as {k}' for k, e in keys.items())}, {person} f, count(*) n
                from {src} where {s('f')} is not null and ({where}) group by all)
    select {names}, sum(n)::bigint {n_name}, count(*)::bigint n_subjects
    from tf group by all having count(*) > {args.min_subjects} order by {names}"""


TU = {'TEST_NAME': test, 'MEASUREMENT_UNIT': unit}
deps = [args.input]
build(F['Test'], deps, counts(TU), TSV)
build(F['UnitSource'], deps, counts(TU | {'unit_source': unit_source}, f"{unit} is not null"), TSV)
build(F['ValuesSource'], deps, counts(TU | {'value_source': value_source}, f"{v} is not null"), TSV)
build(RAW['Outcomes'], deps, counts(TU | {'TEST_OUTCOME': s('outcome')}, f"{s('outcome')} is not null", 'n_TEST_OUTCOME'), TSV)

# --- Reference ranges: sums carried through the person stage so the means are over records. A mean is kept only when
# more than --min-subjects people have that limit and it is on at least --min-limit-share of the bin's records with a
# limit (a one-sided test gets no mean for its rare other side); a bin left with neither mean is dropped, and mask()
# then counts its records as left out.
mean = lambda side: f"""case when count(*) filter (where n_{side} > 0) > {args.min_subjects}
                                  and sum(n_{side}) >= {args.min_limit_share} * sum(n)
                             then round(sum(sum_{side}) / sum(n_{side}), 6) end"""
build(RAW['Reference'], deps, f"""
    with tf as (select {test} TEST_NAME, {unit} MEASUREMENT_UNIT, {demo} DEMOGRAPHICS_BIN, {person} f, count(*) n,
                       sum({num('ref_low')}) sum_low, count({num('ref_low')}) n_low,
                       sum({num('ref_high')}) sum_high, count({num('ref_high')}) n_high
                from {src} where {s('f')} is not null and {demo} is not null
                                 and ({num('ref_low')} is not null or {num('ref_high')} is not null)
                group by all),
         b as (select TEST_NAME, MEASUREMENT_UNIT, DEMOGRAPHICS_BIN,
                      {mean('low')} REFERENCE_RANGE_LOW_MEAN, {mean('high')} REFERENCE_RANGE_HIGH_MEAN,
                      sum(n)::bigint n_records, count(*)::bigint n_subjects
               from tf group by all having count(*) > {args.min_subjects})
    select * from b where REFERENCE_RANGE_LOW_MEAN is not null or REFERENCE_RANGE_HIGH_MEAN is not null
    order by TEST_NAME, MEASUREMENT_UNIT, DEMOGRAPHICS_BIN""", TSV)


def mask(name, cat_col, row_cat, n_col):
    """Secondary suppression of F[name] (built unmasked in RAW[name]): per test x unit with published rows, the people
    in the rows not published (row_cat null, or a category not in the table) must be 0 or > --min-subjects. Otherwise
    drop the published category with the fewest people (then records, then name) and check again."""
    out, raw = F[name], RAW[name]
    if not stale(out, [raw]):
        log(f"Cached {out.name}")
        return
    key = "coalesce(TEST_NAME, '') t, coalesce(MEASUREMENT_UNIT, '') u"
    con.sql(f"""create or replace temp table pub as select {key}, {cat_col} c, n_subjects::bigint s, {n_col}::bigint n
                from read_csv('{raw}', delim = '\t', header = true, all_varchar = true)""")
    rows = f"""select coalesce({test}, '') t, coalesce({unit}, '') u, {row_cat} c, {person} f
               from {src} where {s('f')} is not null"""
    left = lambda base: f"""
        select t, u, count(*) people from (
            select distinct r.t, r.u, r.f from ({base}) r semi join (select distinct t, u from pub) g using (t, u)
            anti join pub p on r.t = p.t and r.u = p.u and r.c is not distinct from p.c)
        group by all having count(*) <= {args.min_subjects}"""
    # one pass over the input; then the rows of the flagged groups only, kept in memory while categories are dropped
    con.sql(f"create or replace temp table flag as {left(rows)}")
    n_flag, rounds, dropped = con.sql("select count(*) from flag").fetchone()[0], 0, 0
    if n_flag:
        con.sql(f"""create or replace temp table k as select distinct r.* from ({rows}) r semi join flag using (t, u)""")
    while con.sql("select count(*) from flag").fetchone()[0]:
        rounds += 1
        con.sql("""delete from pub using (select t, u, c from (
                       select p.t, p.u, p.c, row_number() over (partition by p.t, p.u order by p.s, p.n, p.c) r
                       from pub p semi join flag using (t, u)) where r = 1) d
                   where pub.t = d.t and pub.u = d.u and pub.c = d.c""")
        dropped += con.sql("select count(*) from flag").fetchone()[0]
        con.sql(f"create or replace temp table flag as {left('select * from k')}")
    raw_rows = con.sql(f"select count(*) from read_csv('{raw}', delim = '\t', header = true, all_varchar = true)").fetchone()[0]
    part = out.with_name(out.name + '.part')
    con.sql(f"""copy (select r.* from read_csv('{raw}', delim = '\t', header = true, all_varchar = true) r
                      semi join pub p on coalesce(r.TEST_NAME, '') = p.t and coalesce(r.MEASUREMENT_UNIT, '') = p.u
                                         and r.{cat_col} = p.c
                      order by all) to '{part}' ({TSV})""")
    os.replace(part, out)
    log(f"Built {out.name}: {n_flag:,} test x unit groups masked, {dropped:,} more rows dropped "
        f"({raw_rows:,} -> {raw_rows - dropped:,}) in {rounds} round(s)")


mask('Outcomes', 'TEST_OUTCOME', s('outcome'), 'n_TEST_OUTCOME')
mask('Reference', 'DEMOGRAPHICS_BIN',
     f"case when {num('ref_low')} is not null or {num('ref_high')} is not null then {demo} end", 'n_records')

# --- Deciles from cumulative counts over the (much smaller) test x unit x value table; null keys are '' here so the
# joins match them, and null again in the output
build(VC, deps, f"select coalesce({test}, '') test, coalesce({unit}, '') unit, {v} v, count(*) n from {src} where {v} is not null group by all")
dcols = ', '.join(f"min(v) filter (where cum * 10 >= {q} * tot) d{q}" for q in range(1, 10))
build(F['Values'], [*deps, VC], f"""
    with tf as (select coalesce({test}, '') test, coalesce({unit}, '') unit, {person} f, count(*) n
                from {src} where {s('f')} is not null and {v} is not null group by all),
         p as (select test, unit, count(*) // 10 n_subjects, sum(n)::bigint // 10 n_records
               from tf group by all having count(*) // 10 > {args.min_subjects}),
         c as (select vc.*, sum(n) over (partition by test, unit order by v rows unbounded preceding) cum,
                            sum(n) over (partition by test, unit) tot
               from read_parquet('{VC}') vc semi join p using (test, unit)),
         d as (select test, unit, {dcols} from c group by all),
         l as (unpivot d on {', '.join(f'd{q}' for q in range(1, 10))} into name k value x)
    select nullif(test, '') TEST_NAME, nullif(unit, '') MEASUREMENT_UNIT, n_subjects::bigint n_subjects, n_records::bigint n_records,
           cast(substr(k, 2) as integer) / 10 decile, x decile_MEASUREMENT_VALUE
    from l join p using (test, unit) order by TEST_NAME, MEASUREMENT_UNIT, decile""", TSV)

# --- Check: no table has a row with too few people
for name, path in F.items():
    rows, low = con.sql(f"select count(*), count(*) filter (where try_cast(n_subjects as bigint) <= {args.min_subjects}) "
                        f"from read_csv('{path}', delim = '\t', header = true, all_varchar = true)").fetchone()
    print(f"  {path.name:30s} {rows:>10,} rows  {path.stat().st_size / 2**20:8.2f} MB")
    if low:
        raise SystemExit(f"{path}: {low} rows with n_subjects <= {args.min_subjects}")
log("Done")

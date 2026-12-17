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
  [out] summaryPosNeg        TEST_NAME, MEASUREMENT_UNIT, POS_NEG, n_POS_NEG, n_subjects: results given as a reading, not
                             a number, the same way on every test (so the OMOP mapping doesn't change it). POS / NEG: the
                             free text is a positive / negative text of the reviewed pos/neg table, an any-test one or a
                             test-specific one decided the same on every OMOP_ID (summaries_check.posneg_lookup(); also
                             next to a number, e.g. "1+" on a urine strip); else, with no number, BELOW / ABOVE: the
                             engine parsed a "<x" / ">x" from it ("alle" / "yli" included; extracted::TEST_OUTCOME_TEXT).
                             Other rows are not counted. upstreamSettings.yaml has the table's sha256 and whether the
                             engine run read the same one.
  [out] summaryReference     TEST_NAME, MEASUREMENT_UNIT, DEMOGRAPHICS_BIN (Adult-Male, Adult-Female, Minor-Male,
                             Minor-Female; minor = age < --adult-age), then per side (low, high): REFERENCE_RANGE_<SIDE>_MEDIAN
                             (median over the side's records: the smallest limit with >= half of them at or below it;
                             rounded to 2 decimals, below 0.1 to 2 significant digits), n_records_<side>, n_subjects_<side>
                             (the records and people behind that median). A side is published only when more than
                             --min-subjects people have that limit and it is on >= --min-limit-share of the bin's
                             records with a limit; otherwise its three cells are blank (its limits are noise). No row
                             totals: with them, people with only one side could be computed. Bins with neither side are
                             dropped.

  [out] upstreamSettings.yaml the settings behind these tables (--min-subjects and what follows from it, --min-limit-share,
                             --adult-age, the masked tables) and the unit injection's (commit, sha256 and settings of
                             the injection results in the refs lock; checked against the sha256 the engine run logged,
                             when its <run>.log is next to the input), for kanta_lab_harmonisation_public

  [cache] value_counts       TEST_NAME x unit x value -> records, for the deciles (row-level detail: not for export)

summaryOutcomes, summaryPosNeg and summaryReference are masked against back-calculation: per test x unit, the records
left out of the published rows (no outcome / no reading / no range or no age-sex, or a category with too few people)
can be computed as summaryTest's n_records minus the published ones, so they must cover nobody or more than
--min-subjects people. Where they don't, the smallest published category is dropped too, until they do (secondary
suppression). summaryReference is checked once per side (summaryTest minus the published low sides, then minus the
published high sides): a side that is dropped loses its median and its counts together, and a bin left with neither
side is dropped. Counts are never blanked on their own. The two source tables are not masked: their leftover only
says how records were processed (unit or value source), nothing about the people.

At the end, kanta.report.summaries_check checks the tables again from the run, with its own code (people counts,
summaryReference counts, back-calculation against summaryTest per table and side); the run fails when it finds a
problem.

People are counted in two plain group-bys (key x person, then key), which spill to disk, instead of count(distinct).
Each file is rebuilt when missing, older than the input, or with --force; --test uses everyone whose FINNGENID hashes to
1 in --test-every (default 30, ~10M of 276M rows), the same rows in every table (_test names).

Usage
-----
  python -m kanta.report.summaries [--input <engine_output>.parquet] [--test]

--input defaults to the most recent engine run in $KANTA_DATA_ROOT/engine (latest date in the folder name;
KANTA_DATA_ROOT: see kanta.config).
"""
import argparse, itertools, json, os, re, time
from pathlib import Path
import duckdb
from kanta import config, log_utils
from kanta.refs import lock as refs_lock
from kanta.report import summaries_check
from kanta.runs import RAM_GB, default_threads, latest_engine_output, run_file

# short name -> (engine output column, release column)
COLUMNS = {
    'f': ('FINNGENID', 'FINNGENID'), 'test_name': ('TEST_NAME_ABBREVIATION', 'TEST_NAME'),
    'unit_post_inj': ('cleaned-post-inj::MEASUREMENT_UNIT', 'MEASUREMENT_UNIT_POST_INJ'),
    'unit_pre_inj': ('cleaned-pre-inj::MEASUREMENT_UNIT', 'MEASUREMENT_UNIT_PRE_INJ'),
    'unit_extracted': ('IS_UNIT_EXTRACTED', 'IS_UNIT_EXTRACTED'),
    'v': ('MEASUREMENT_VALUE', 'MEASUREMENT_VALUE_CLEANED'), 'v_extracted': ('IS_VALUE_EXTRACTED', 'IS_VALUE_EXTRACTED'),
    'qc_pass': ('QC_PASS', 'QC_PASS'), 'outcome': ('TEST_OUTCOME', 'TEST_OUTCOME'),
    'free_text': ('MEASUREMENT_FREE_TEXT', 'MEASUREMENT_FREE_TEXT'),
    'outcome_text': ('extracted::TEST_OUTCOME_TEXT', 'TEST_OUTCOME_TEXT_EXTRACTED'),
    'sex': ('SEX', 'SEX'), 'age': ('EVENT_AGE', 'EVENT_AGE'),
    'ref_low': ('REFERENCE_RANGE_LOWER_VALUE', 'REFERENCE_RANGE_LOW_VALUE'),
    'ref_high': ('REFERENCE_RANGE_UPPER_VALUE', 'REFERENCE_RANGE_HIGH_VALUE'),
}
TABLES = ('Test', 'UnitSource', 'ValuesSource', 'Values', 'Outcomes', 'PosNeg', 'Reference')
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
                help="summaryReference: publish a side's median (low or high limit) only if that side is on at least this share of the "
                     "bin's records with a limit (default: 0.1)")
ap.add_argument('--adult-age', type=float, default=18, help="Age from which a record is Adult rather than Minor (default: 18)")
ap.add_argument('--run-name', help="Engine run name for upstreamSettings.yaml (default: the input's file name "
                "without extension; the WDL passes <prefix>_<date>, since its parquet is named <prefix>.parquet)")
ap.add_argument('--force', action='store_true', help="Rebuild every file")
ap.add_argument('--memory-limit', default=f"{int(RAM_GB * 0.5)}GB",
                help=f"duckdb memory limit; it spills beyond it (default: 50%% of RAM, here {int(RAM_GB * 0.5)}GB)")
ap.add_argument('--threads', type=int, default=default_threads(), help=f"duckdb threads (default: the CPUs, at most one per 2 GB of RAM; here {default_threads()})")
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
# the masked tables before masking: not for export
RAW = {name: args.out_cache / f"summary{name}_unmasked{sfx}.tsv" for name in ('Outcomes', 'PosNeg', 'Reference')}
TSV = "format csv, delimiter '\t', header true, nullstr ''"


def stale(out, deps, header=None):
    """Rebuild when forced, missing, older than a dependency, or (header: a column it must have) in an older format."""
    if args.force or not out.exists() or any(out.stat().st_mtime < d.stat().st_mtime for d in deps):
        return True
    return header is not None and header not in out.open().readline().rstrip('\n').split('\t')


def build(out, deps, sql, options='format parquet', header=None):
    """Write `sql` to `out` unless it is newer than all `deps` (and has the column `header`, when given)."""
    if not stale(out, deps, header):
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
# a reading instead of a number: pos/neg from the free text first (also next to a number), then "<x" / ">x". The pos/neg
# lookup is the same on every test (summaries_check.posneg_lookup), joined on the free text for summaryPosNeg only
pn_lookup, pn_counts = summaries_check.posneg_lookup()
con.register('pn_df', pn_lookup)
con.sql("create temp table pn_lookup as select * from pn_df")
log("pos/neg lookup texts: " + ", ".join(f"{k} {n:,}" for k, n in pn_counts.items()))
src_pn = f"(select * from {src} r left join pn_lookup on cast(r.{col('free_text')} as varchar) = pn_text)"
pos_neg = f"""case pn_val when '1' then 'POS' when '0' then 'NEG' else
                  case when {v} is null and starts_with({s('outcome_text')}, '<') then 'BELOW'
                       when {v} is null and starts_with({s('outcome_text')}, '>') then 'ABOVE' end end"""
sex = f"case lower({s('sex')}) when 'male' then 'Male' when 'm' then 'Male' when 'female' then 'Female' when 'f' then 'Female' end"
demo = f"(case when {num('age')} < {args.adult_age} then 'Minor' when {num('age')} >= {args.adult_age} then 'Adult' end) || '-' || {sex}"


def counts(keys, where='true', n_name='n_records', source=None):
    """n_records and n_subjects per `keys` ({output name: expression}), people counted as key x person -> key; from
    `source` (default: the input)."""
    names = ', '.join(keys)
    return f"""
    with tf as (select {', '.join(f'{e} as {k}' for k, e in keys.items())}, {person} f, count(*) n
                from {source or src} where {s('f')} is not null and ({where}) group by all)
    select {names}, sum(n)::bigint {n_name}, count(*)::bigint n_subjects
    from tf group by all having count(*) > {args.min_subjects} order by {names}"""


TU = {'TEST_NAME': test, 'MEASUREMENT_UNIT': unit}
deps = [args.input]
build(F['Test'], deps, counts(TU), TSV)
build(F['UnitSource'], deps, counts(TU | {'unit_source': unit_source}, f"{unit} is not null"), TSV)
build(F['ValuesSource'], deps, counts(TU | {'value_source': value_source}, f"{v} is not null"), TSV)
build(RAW['Outcomes'], deps, counts(TU | {'TEST_OUTCOME': s('outcome')}, f"{s('outcome')} is not null", 'n_TEST_OUTCOME'), TSV)
build(RAW['PosNeg'], deps, counts(TU | {'POS_NEG': pos_neg}, f"{pos_neg} is not null", 'n_POS_NEG', src_pn), TSV)

# --- Reference ranges, per side (low, high) of each test x unit x bin. A side is published only when more than
# --min-subjects people have that limit and it is on at least --min-limit-share of the bin's records with a limit (a
# one-sided test's rare other side is noise); its median is over its records, from a small limit-value x records
# table (no quantiles over the full data); a bin left with neither side is dropped, and mask() then counts its records
# as left out. Keys are '' instead of null so the joins match them.
REF_VC = args.out_cache / f"reference_values{sfx}.parquet"   # test x unit x bin x side x limit -> records (cache)
key3 = f"coalesce({test}, '') t, coalesce({unit}, '') u, {demo} b"
build(REF_VC, deps, f"""
    select {key3}, 'low' side, {num('ref_low')} v, count(*) n from {src}
    where {s('f')} is not null and {demo} is not null and {num('ref_low')} is not null group by all
    union all
    select {key3}, 'high' side, {num('ref_high')} v, count(*) n from {src}
    where {s('f')} is not null and {demo} is not null and {num('ref_high')} is not null group by all""")
# rounded to 2 decimals, below 0.1 to 2 significant digits (0.002087 -> 0.0021)
rnd = lambda x: f"""case when {x} = 0 then 0 else round({x} * pow(10, greatest(2, 1 - floor(log10(abs({x})))))) /
                                                pow(10, greatest(2, 1 - floor(log10(abs({x}))))) end"""
side_cols = lambda side: f"""case when {side}_ok then {rnd(f'med_{side}')} end REFERENCE_RANGE_{side.upper()}_MEDIAN,
                             case when {side}_ok then recs_{side} end n_records_{side},
                             case when {side}_ok then people_{side} end n_subjects_{side}"""
build(RAW['Reference'], [*deps, REF_VC], f"""
    with tf as (select {key3}, {person} f, count(*) n, count({num('ref_low')}) n_low, count({num('ref_high')}) n_high
                from {src} where {s('f')} is not null and {demo} is not null
                                 and ({num('ref_low')} is not null or {num('ref_high')} is not null)
                group by all),
         g as (select t, u, b, sum(n) recs,
                      sum(n_low)::bigint recs_low, count(*) filter (where n_low > 0)::bigint people_low,
                      sum(n_high)::bigint recs_high, count(*) filter (where n_high > 0)::bigint people_high
               from tf group by all),
         ok as (select *, people_low > {args.min_subjects} and recs_low >= {args.min_limit_share} * recs low_ok,
                          people_high > {args.min_subjects} and recs_high >= {args.min_limit_share} * recs high_ok
                from g),
         c as (select *, sum(n) over (partition by t, u, b, side order by v rows unbounded preceding) cum,
                         sum(n) over (partition by t, u, b, side) tot
               from read_parquet('{REF_VC}')),
         m as (select t, u, b, min(v) filter (where side = 'low' and cum * 2 >= tot) med_low,
                      min(v) filter (where side = 'high' and cum * 2 >= tot) med_high
               from c group by all)
    select nullif(t, '') TEST_NAME, nullif(u, '') MEASUREMENT_UNIT, b DEMOGRAPHICS_BIN, {side_cols('low')},
           {side_cols('high')}
    from ok join m using (t, u, b) where low_ok or high_ok
    order by TEST_NAME, MEASUREMENT_UNIT, DEMOGRAPHICS_BIN""", TSV, header='REFERENCE_RANGE_LOW_MEDIAN')


def suppress(label, pub_sql, row_cat, source=None):
    """Secondary suppression of one set of published categories. pub_sql gives them as (t, u, c, s people, n records);
    rows (all of the input's) put each record in a category with row_cat (null: in none). Per test x unit with any
    published category, the people in the records not published (row_cat null, or a category not in the set) must be 0
    or > --min-subjects; otherwise the published category with the fewest people (then records, then name) is dropped
    and the check repeated. Leaves the surviving categories in temp table pub_<label>; returns (groups masked,
    categories dropped, rounds). `source`: the rows (default: the input)."""
    pub = f"pub_{label}"
    con.sql(f"create or replace temp table {pub} as {pub_sql}")
    rows = f"""select coalesce({test}, '') t, coalesce({unit}, '') u, {row_cat} c, {person} f
               from {source or src} where {s('f')} is not null"""
    left = lambda base: f"""
        select t, u, count(*) people from (
            select distinct r.t, r.u, r.f from ({base}) r semi join (select distinct t, u from {pub}) g using (t, u)
            anti join {pub} p on r.t = p.t and r.u = p.u and r.c is not distinct from p.c)
        group by all having count(*) <= {args.min_subjects}"""
    # one pass over the input; then the rows of the flagged groups only, kept in memory while categories are dropped
    con.sql(f"create or replace temp table flag as {left(rows)}")
    n_flag, rounds, dropped = con.sql("select count(*) from flag").fetchone()[0], 0, 0
    if n_flag:
        con.sql(f"""create or replace temp table k as select distinct r.* from ({rows}) r semi join flag using (t, u)""")
    while con.sql("select count(*) from flag").fetchone()[0]:
        rounds += 1
        con.sql(f"""delete from {pub} using (select t, u, c from (
                        select p.t, p.u, p.c, row_number() over (partition by p.t, p.u order by p.s, p.n, p.c) r
                        from {pub} p semi join flag using (t, u)) where r = 1) d
                    where {pub}.t = d.t and {pub}.u = d.u and {pub}.c = d.c""")
        dropped += con.sql("select count(*) from flag").fetchone()[0]
        con.sql(f"create or replace temp table flag as {left('select * from k')}")
    return n_flag, dropped, rounds


def mask(name, cat_col, sides, source=None):
    """F[name] from RAW[name] (unmasked) with secondary suppression (suppress()) for each of `sides`: (label, its people
    column, its records column, its columns, row_cat). A side's columns are kept where its category survives, blank
    elsewhere; a row is kept where any side survives. summaryOutcomes has one side (the whole row), summaryReference
    two (low, high: each checked against summaryTest on its own, as each can be subtracted from it on its own)."""
    out, raw = F[name], RAW[name]
    if not stale(out, [raw]):
        log(f"Cached {out.name}")
        return
    rd = f"read_csv('{raw}', delim = '\t', header = true, all_varchar = true)"
    key = "coalesce(TEST_NAME, '') t, coalesce(MEASUREMENT_UNIT, '') u"
    raw_rows = con.sql(f"select count(*) from {rd}").fetchone()[0]
    notes = []
    for label, s_col, n_col, _, row_cat in sides:
        n_flag, dropped, rounds = suppress(label, f"""
            select {key}, {cat_col} c, {s_col}::bigint s, {n_col}::bigint n from {rd} where {s_col} is not null""", row_cat,
            source)
        notes.append(f"{label}: {n_flag:,} test x unit groups masked, {dropped:,} categories dropped in {rounds} round(s)")
    on = lambda l: (f"coalesce(r.TEST_NAME, '') = pub_{l}.t and coalesce(r.MEASUREMENT_UNIT, '') = pub_{l}.u "
                    f"and r.{cat_col} = pub_{l}.c")
    cols = ", ".join(f'case when pub_{l}.c is not null then r."{c}" end "{c}"' for l, _, _, cs, _ in sides for c in cs)
    part = out.with_name(out.name + '.part')
    con.sql(f"""copy (select r.TEST_NAME, r.MEASUREMENT_UNIT, r.{cat_col}, {cols} from {rd} r
                      {' '.join(f'left join pub_{l} on {on(l)}' for l, *_ in sides)}
                      where {' or '.join(f'pub_{l}.c is not null' for l, *_ in sides)}
                      order by all) to '{part}' ({TSV})""")
    os.replace(part, out)
    rows = con.sql(f"select count(*) from read_csv('{out}', delim = '\t', header = true)").fetchone()[0]
    log(f"Built {out.name}: {'; '.join(notes)} ({raw_rows:,} -> {rows:,} rows)")


mask('Outcomes', 'TEST_OUTCOME',
     [('outcome', 'n_subjects', 'n_TEST_OUTCOME', ['n_TEST_OUTCOME', 'n_subjects'], s('outcome'))])
mask('PosNeg', 'POS_NEG', [('posneg', 'n_subjects', 'n_POS_NEG', ['n_POS_NEG', 'n_subjects'], pos_neg)], src_pn)
mask('Reference', 'DEMOGRAPHICS_BIN',
     [(side, f'n_subjects_{side}', f'n_records_{side}',
       [f'REFERENCE_RANGE_{side.upper()}_MEDIAN', f'n_records_{side}', f'n_subjects_{side}'],
       f"case when {num('ref_' + side)} is not null then {demo} end") for side in ('low', 'high')])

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
    rd = f"read_csv('{path}', delim = '\t', header = true, all_varchar = true)"
    people = [c for c in con.sql(f"select * from {rd} limit 0").columns if c.startswith('n_subjects')]
    small = ' or '.join(f"try_cast({c} as bigint) <= {args.min_subjects}" for c in people) or 'false'
    rows, low = con.sql(f"select count(*), count(*) filter (where {small}) from {rd}").fetchone()
    print(f"  {path.name:30s} {rows:>10,} rows  {path.stat().st_size / 2**20:8.2f} MB")
    if low:
        raise SystemExit(f"{path}: {low} rows with n_subjects <= {args.min_subjects}")


# --- upstreamSettings.yaml: the settings behind these tables, and the unit injection's (from the refs lock)
def yaml_value(v):
    """A scalar as YAML: numbers (also numbers written as text, as the lock's settings are) bare, text quoted."""
    if v is None or v == '':
        return 'null'
    if isinstance(v, bool):
        return str(v).lower()
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    if isinstance(v, (int, float)):
        return repr(v)
    try:
        float(v)
        return str(v)
    except ValueError:
        return json.dumps(str(v), ensure_ascii=False)


def injection_in_run(sha):
    """True / False: the engine run's log (<run>.log next to the input) names the same injection results (by the sha256
    prefix it logs); None when there is no log to check (e.g. in the WDL, where only the parquet is localized)."""
    log_file = run_file(args.input, f"{args.input.stem}.log")
    if log_file is None:
        return None
    with open(log_file, errors='replace') as fh:
        for line in fh:
            m = re.search(r"Reference injection: pinned snapshot .*?sha256 ([0-9a-f]+)", line)
            if m:
                return bool(sha) and sha.startswith(m.group(1))
    return None


def table_in_run(path):
    """True / False: the engine run's log (its META table lines, kanta.log_utils) lists this engine/data table with the
    same sha256; None when there is no log, or it doesn't list the table."""
    log_file = run_file(args.input, f"{args.input.stem}.log")
    if log_file is None:
        return None
    name = Path(path).relative_to(Path(config.__file__).parent).as_posix()
    with open(log_file, errors='replace') as fh:
        head = ''.join(itertools.islice(fh, 1000))   # the META lines are at the top
    for key, value in log_utils.parse_header(head):
        table, _, sha = value.partition(' sha256 ')
        if key == 'table' and table == name:
            return sha.strip() == refs_lock.sha256(path)
    return None


pn_sha = refs_lock.sha256(config.POS_TEXT_MAP_FILE)
pn_match = table_in_run(config.POS_TEXT_MAP_FILE)
if pn_match is False:
    print(f"WARNING: {config.POS_TEXT_MAP_FILE.name} (sha256 {pn_sha[:12]}) is not the one the engine run read: "
          f"summaryPosNeg's pos/neg texts may differ from the run's")
inj = refs_lock.read_lock().get('injection', {})
inj_settings = refs_lock.parse_settings(inj.get('settings', ''))
inj_match = injection_in_run(inj.get('sha256', ''))
if inj_match is False:
    print(f"WARNING: the refs lock's injection results (sha256 {inj.get('sha256', '')[:12]}) are not the ones the engine "
          f"run logged: the injection settings in upstreamSettings{sfx}.yaml may not be this run's")
m = args.min_subjects
lines = [
    "# Written by kanta.report.summaries (kanta_lab_preprocessing): the settings behind the summary tables of this folder.",
    f"source_run: {yaml_value(args.run_name or args.input.stem)}  # the engine run they were built from",
    f"n_subjects_summary_threshold: {m}  # a row (summaryReference: a side) is published only with more than {m} people",
    f"n_subjects_values_threshold: {10 * (m + 1)}  # summaryValues: only test x unit with n_subjects // 10 > {m}",
    f"reference_min_limit_share: {yaml_value(args.min_limit_share)}  # summaryReference: a side's median only when the "
    "side's limit is on at least this share of the bin's records with a limit",
    f"reference_adult_age: {yaml_value(args.adult_age)}  # summaryReference: Adult from this age, Minor below",
    "reference_statistic: median  # summaryReference: per side, the median limit over the side's records",
    "reference_rounding: \"2 decimals; below 0.1, 2 significant digits\"  # summaryReference medians",
    "masked_tables: [summaryOutcomes, summaryPosNeg, summaryReference]  # secondary suppression against back-calculation "
    "from summaryTest (summaryReference: each side on its own)",
    "pos_neg_table:  # summaryPosNeg: the reviewed pos/neg texts it read (engine/data/pos_text_mapping.tsv)",
    f"  sha256: {yaml_value(pn_sha)}",
    f"  matches_engine_run_log: {yaml_value(pn_match)}  # null: no engine log next to the input, or it lists no tables "
    "(runs before the engine logged them, 2026-12-17)",
    *(f"  {k}: {n}" for k, n in pn_counts.items()),
    f"n_records_unit_injection_threshold: {yaml_value(inj_settings.get('min_count'))}  # unit injection: no-unit records "
    "a TEST_NAME needs to enter it (kanta_lab_injection --min-count)",
    "injection:  # the unit-injection results the engine used (refs lock, src/kanta/refs/refs.lock.tsv)",
    f"  source: {yaml_value(inj.get('source'))}",
    f"  commit: {yaml_value(inj.get('commit'))}",
    f"  results_sha256: {yaml_value(inj.get('sha256'))}",
    f"  fetched: {yaml_value(inj.get('fetched'))}",
    f"  matches_engine_run_log: {yaml_value(inj_match)}  # null: no engine log next to the input to check against",
    "  settings:" + ("" if inj_settings else " {}"),
    *(f"    {k}: {yaml_value(v)}" for k, v in inj_settings.items()),
]
settings_file = args.out / f"upstreamSettings{sfx}.yaml"
settings_file.write_text("\n".join(lines) + "\n")
print(f"  {settings_file.name:30s} injection commit {inj.get('commit', '')[:12] or '-'}, "
      f"min_count {inj_settings.get('min_count', '-')}, matches the run's log: {inj_match}")

# --- Privacy check, independent of the masking above (kanta.report.summaries_check): fail rather than leave tables
# that break the rules
con.close()
problems = summaries_check.check(args.input, args.out, args.out_cache, args.min_subjects, args.adult_age, args.test,
                                 args.test_every, memory_limit=args.memory_limit, threads=args.threads, log=log)
if problems:
    raise SystemExit(f"Privacy check failed ({problems} problem(s)): the tables in {args.out} must not be exported")
log("Done")

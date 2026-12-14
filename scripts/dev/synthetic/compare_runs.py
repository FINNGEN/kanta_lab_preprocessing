#!/usr/bin/env python3
"""Compare two engine runs on the same input (e.g. before and after an engine change, on the synthetic set or a full run).

Reports, per (test, unit after primary injection) pair, what changed in mapping and harmonisation:

  OMOP_ID          same / gained / lost / now 0 (not approved) / was 0 / other concept
  unit fix         MEASUREMENT_UNIT (cleaned, after the test-name fix) changed
  harmonised       value same / changed / lost / gained (rows mode); conversion and unit (both modes)
  QC_PASS, imputed outcome (rows mode); failed-QC rows (pairs mode)

Two modes:
  rows   joins the two outputs on ROWID: every row's old and new values. For small inputs (synthetic, --test runs).
  pairs  group-bys only (memory-safe on a full run): each run's rows per pair with their unit, OMOP id, harmonised unit
         and factor, then the two tables joined on the pair. Value-level changes are read from the conversion.
  auto   (default) pairs when either input has more than --rows-limit rows, else rows.

Writes <out>/pairs.tsv (one line per pair and transition, most rows first) and prints the summary. pairs.tsv lists test
names with row counts: on real data it stays on the data side.

Verdict (for checking an engine change against its plan): <out>/summary.json holds, per field, the rows and test names
that changed (also printed with --json). With --expect and/or --expect-tests, every change outside them is listed as
unexpected and the exit code is 1:
  --expect unit,omop          only these fields may change (none: nothing may change, e.g. a refactor)
  --expect-tests B-HB,P-CRP   changes only in these tests (TEST_NAME_ABBREVIATION)
Fields: rows (rows only in one run, or a pair's row count), unit_post_inj (unit after primary injection), unit
(cleaned MEASUREMENT_UNIT), omop (harmonization_omop::OMOP_ID), harmonised_unit, harmonised_value, factor (conversion
factor), qc (QC_PASS), imputed_outcome (rows mode only).

Example:
  compare_runs.py /mnt/disks/data/kanta/synthetic/engine_baseline/synthetic.parquet \\
                  /mnt/disks/data/kanta/synthetic/engine_new/synthetic.parquet --out /mnt/disks/data/kanta/synthetic/compare
"""
import argparse
import json
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], epilog=__doc__.split('\n', 1)[1],
                             formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument('old', type=Path, help='Main output parquet of the reference run')
ap.add_argument('new', type=Path, help='Main output parquet of the run to check')
ap.add_argument('--out', type=Path, default=None, help='Folder for pairs.tsv (default: next to NEW, compare/)')
ap.add_argument('--mode', choices=['auto', 'rows', 'pairs'], default='auto', help='See above (default: auto)')
ap.add_argument('--rows-limit', type=int, default=5_000_000, help='auto: pairs mode above this many rows (default: 5M)')
ap.add_argument('--top', type=int, default=25, help='Pairs to print per section (default: 25)')
ap.add_argument('--memory-limit', default='4GB', help='duckdb memory limit (default: 4GB)')
ap.add_argument('--threads', type=int, default=4, help='duckdb threads (default: 4)')
ap.add_argument('--tmp', type=Path, default=None, help='duckdb spill folder (default: <out>/tmp)')
ap.add_argument('--expect', default=None,
                help='Fields allowed to change, comma-separated, or none (see above); others make the exit code 1')
ap.add_argument('--expect-tests', default=None,
                help='Tests allowed to change, comma-separated; changes in other tests make the exit code 1')
ap.add_argument('--json', action='store_true', help='Also print summary.json at the end')
args = ap.parse_args()
out = args.out or args.new.parent / 'compare'
out.mkdir(parents=True, exist_ok=True)


def n_rows(path):
    files = [path] if path.is_file() else sorted(path.glob('*.parquet'))
    return sum(pq.ParquetFile(f).metadata.num_rows for f in files)


n_old, n_new = n_rows(args.old), n_rows(args.new)
mode = args.mode if args.mode != 'auto' else ('pairs' if max(n_old, n_new) > args.rows_limit else 'rows')
print(f'rows: old {n_old:,}, new {n_new:,}; mode {mode}')

con = duckdb.connect()
tmp = args.tmp or out / 'tmp'
con.sql(f"set memory_limit='{args.memory_limit}'; set threads={args.threads}; set temp_directory='{tmp}'; "
        "set preserve_insertion_order=false")
C = {'test': 'TEST_NAME_ABBREVIATION', 'post': '"cleaned-post-inj::MEASUREMENT_UNIT"', 'unit': 'MEASUREMENT_UNIT',
     'omop': '"harmonization_omop::OMOP_ID"', 'hu': '"harmonization_omop::MEASUREMENT_UNIT"',
     'hv': '"harmonization_omop::MEASUREMENT_VALUE"', 'cf': '"harmonization_omop::CONVERSION_FACTOR"',
     'qc': 'QC_PASS', 'imp': '"imputed::TEST_OUTCOME"'}
sel = ', '.join(f'coalesce(cast({v} as varchar), \'NA\') {k}' for k, v in C.items())
OMOP_CHANGE = """case when omop_old = omop_new then 'same'
       when omop_old = 'NA' then 'gained' when omop_new = 'NA' then 'lost'
       when omop_new = '0' then 'now_0' when omop_old = '0' then 'was_0' else 'other_concept' end"""


def show(title, q):
    print(f'\n== {title}')
    print(con.sql(q).df().to_string(index=False))


if mode == 'rows':
    con.sql(f"create view o as select ROWID, {sel} from read_parquet('{args.old}')")
    con.sql(f"create view n as select ROWID, {sel} from read_parquet('{args.new}')")
    con.sql("""create table j as select
        o.test, o.post, n.post post_new, o.unit unit_old, n.unit unit_new,
        o.omop omop_old, n.omop omop_new, o.hu hu_old, n.hu hu_new, o.cf cf_old, n.cf cf_new,
        try_cast(o.hv as double) hv_old, try_cast(n.hv as double) hv_new,
        o.qc qc_old, n.qc qc_new, o.imp imp_old, n.imp imp_new
      from o join n using (ROWID)""")
    print(f'joined on ROWID: {con.sql("select count(*) from j").fetchone()[0]:,}')
    bad = con.sql('select count(*) from j where post <> post_new').fetchone()[0]
    print(f'rows whose unit after primary injection differs (0 when the input and the injection are the same): {bad:,}')
    con.sql(f"""create table k as select *, {OMOP_CHANGE} omop_change,
      case when hv_old is null and hv_new is null then 'none'
           when hv_old is null then 'gained' when hv_new is null then 'lost'
           when abs(hv_old - hv_new) <= 1e-6 * greatest(abs(hv_old), abs(hv_new), 1e-12) then 'same'
           else 'changed' end hv_change
      from j""")
    show('OMOP_ID transitions (rows)', "select omop_change, count(*) n_rows from k group by 1 order by 2 desc")
    show('harmonised value (rows)', "select hv_change, count(*) n_rows from k group by 1 order by 2 desc")
    show('harmonised unit (rows with a harmonised unit in both runs)',
         "select lower(hu_old) <> lower(hu_new) case_insensitive_change, hu_old <> hu_new text_change, count(*) n_rows "
         "from k where hu_old <> 'NA' and hu_new <> 'NA' group by all order by 3 desc")
    show('cleaned unit changed by the test-name fix (rows)', "select unit_old <> unit_new changed, count(*) n_rows from k group by 1")
    show('QC_PASS (rows)', "select qc_old, qc_new, count(*) n_rows from k group by all order by 3 desc")
    show('imputed outcome changed (rows)', "select imp_old = imp_new same, count(*) n_rows from k group by 1")
    pairs = con.sql("""select test, post unit_post_inj, unit_old, unit_new, omop_old, omop_new, hu_old, hu_new, cf_old,
        cf_new, omop_change, hv_change, count(*) n_rows from k group by all order by n_rows desc, test""").df()
else:
    # per run: rows per pair x (unit, omop, harmonised unit, factor), with the rows that have a harmonised value and
    # those that failed QC; then one line per pair (its most common combination) and the two runs joined on the pair
    for name, path in (('o', args.old), ('n', args.new)):
        con.sql(f"""create table {name}_agg as select test, post, unit, omop, hu, cf, count(*) n,
                      count(try_cast(hv as double)) n_hv, count(*) filter (where qc = '0') n_qc0
                    from (select {sel} from read_parquet('{path}')) group by all""")
        con.sql(f"""create table {name}_pair as select test, post, arg_max(unit, n) unit, arg_max(omop, n) omop,
                      arg_max(hu, n) hu, arg_max(cf, n) cf, sum(n)::bigint n, sum(n_hv)::bigint n_hv,
                      sum(n_qc0)::bigint n_qc0,
                      count(*) combos from {name}_agg group by all""")
        multi = con.sql(f"select count(*), coalesce(sum(n), 0) from {name}_pair where combos > 1").fetchone()
        print(f"{'old' if name == 'o' else 'new'}: {con.sql(f'select count(*) from {name}_pair').fetchone()[0]:,} pairs; "
              f"{multi[0]:,} pairs ({multi[1]:,} rows) with more than one mapping combination (the most common one used)")
    con.sql(f"""create table k as select coalesce(o.test, n.test) test, coalesce(o.post, n.post) post,
        o.unit unit_old, n.unit unit_new, coalesce(o.omop, 'NA') omop_old, coalesce(n.omop, 'NA') omop_new,
        o.hu hu_old, n.hu hu_new, o.cf cf_old, n.cf cf_new, coalesce(o.n, 0) n_old, coalesce(n.n, 0) n_new,
        coalesce(o.n_hv, 0) hv_old, coalesce(n.n_hv, 0) hv_new, coalesce(o.n_qc0, 0) qc0_old, coalesce(n.n_qc0, 0) qc0_new
      from o_pair o full join n_pair n using (test, post)""")
    con.sql(f"""create table k2 as select *, {OMOP_CHANGE} omop_change,
        case when hv_old = 0 and hv_new = 0 then 'none' when hv_old = 0 then 'gained' when hv_new = 0 then 'lost'
             when cf_old = cf_new or (cf_old = '1' and cf_new = '1') then 'same factor'
             else 'other factor' end hv_change
      from k""")
    only = con.sql("select sum(n_old) filter (where n_new = 0), sum(n_new) filter (where n_old = 0) from k2").fetchone()
    print(f'rows in pairs found in only one run (the unit after primary injection differs: other input or injection): '
          f'old {only[0] or 0:,}, new {only[1] or 0:,}')
    show('OMOP_ID transitions (rows of the new run)', "select omop_change, count(*) pairs, sum(n_new)::bigint n_rows from k2 "
         "group by 1 order by 3 desc")
    show('harmonised value (rows with a harmonised value, old -> new)',
         "select hv_change, count(*) pairs, sum(hv_old)::bigint hv_rows_old, sum(hv_new)::bigint hv_rows_new from k2 group by 1 order by 4 desc")
    show('harmonised unit (pairs with one in both runs)',
         "select lower(hu_old) <> lower(hu_new) case_insensitive_change, hu_old <> hu_new text_change, count(*) pairs, "
         "sum(n_new)::bigint n_rows from k2 where hu_old <> 'NA' and hu_new <> 'NA' group by all order by 4 desc")
    show('cleaned unit changed by the test-name fix', "select unit_old <> unit_new changed, count(*) pairs, sum(n_new)::bigint n_rows "
         "from k2 where n_old > 0 and n_new > 0 group by 1")
    show('failed QC (QC_PASS 0)', "select sum(qc0_old)::bigint rows_old, sum(qc0_new)::bigint rows_new from k2")
    pairs = con.sql("""select test, post unit_post_inj, unit_old, unit_new, omop_old, omop_new, hu_old, hu_new, cf_old,
        cf_new, omop_change, hv_change, n_old, n_new n_rows, hv_old hv_rows_old, hv_new hv_rows_new, qc0_old, qc0_new
      from k2 order by n_rows desc, test""").df()

FIELDS = ['rows', 'unit_post_inj', 'unit', 'omop', 'harmonised_unit', 'harmonised_value', 'factor', 'qc',
          'imputed_outcome']
if mode == 'rows':
    joined = con.sql('select count(*) from k').fetchone()[0]
    table, weight = 'k', '1'
    cond = {'unit_post_inj': "post is distinct from post_new", 'unit': "unit_old is distinct from unit_new",
            'omop': "omop_old is distinct from omop_new", 'harmonised_unit': "hu_old is distinct from hu_new",
            'harmonised_value': "hv_change not in ('same', 'none')", 'factor': "cf_old is distinct from cf_new",
            'qc': "qc_old is distinct from qc_new", 'imputed_outcome': "imp_old is distinct from imp_new"}
else:
    both = "n_old > 0 and n_new > 0 and "
    table, weight = 'k2', 'greatest(n_old, n_new)'
    cond = {'rows': "n_old <> n_new", 'unit_post_inj': "n_old = 0 or n_new = 0",
            'unit': both + "unit_old is distinct from unit_new", 'omop': both + "omop_old <> omop_new",
            'harmonised_unit': both + "hu_old is distinct from hu_new",
            'harmonised_value': both + "hv_change in ('lost', 'gained', 'other factor')",
            'factor': both + "cf_old is distinct from cf_new", 'qc': "qc0_old <> qc0_new"}
changes = {}
for field, where in cond.items():
    t = con.sql(f"select test, sum({weight})::bigint n from {table} where {where} group by 1 order by 2 desc, 1").df()
    if len(t):
        changes[field] = {'rows': int(t.n.sum()), 'tests': t.test.tolist()}
if mode == 'rows' and (n_old != joined or n_new != joined):  # rows that are in one run only (no test to name)
    changes['rows'] = {'rows': int(n_old - joined + n_new - joined), 'tests': []}
expect = None if args.expect is None else ([] if args.expect.strip().lower() == 'none'
                                           else [f.strip() for f in args.expect.split(',') if f.strip()])
expect_tests = None if args.expect_tests is None else [t.strip() for t in args.expect_tests.split(',') if t.strip()]
unknown = sorted(set(expect or []) - set(FIELDS))
if unknown:
    raise SystemExit(f'--expect: unknown field(s) {unknown}; fields: {", ".join(FIELDS)}')
unexpected = {}
for field, ch in changes.items():
    if expect is not None and field not in expect:
        unexpected[field] = {'rows': ch['rows'], 'tests': ch['tests'][:50], 'why': 'field not expected'}
    elif expect_tests is not None:
        other = [t for t in ch['tests'] if t not in expect_tests]
        if other or (field == 'rows' and not ch['tests']):
            unexpected[field] = {'tests': other[:50], 'why': 'tests not expected' if other else 'rows in one run only'}
checked = expect is not None or expect_tests is not None
summary = {'mode': mode, 'rows_old': int(n_old), 'rows_new': int(n_new),
           'changed': {f: {'rows': c['rows'], 'n_tests': len(c['tests']), 'tests': c['tests'][:50]}
                       for f, c in changes.items()},
           'expect': expect, 'expect_tests': expect_tests, 'unexpected': unexpected,
           'status': ('unexpected' if unexpected else 'ok') if checked else 'not checked'}
(out / 'summary.json').write_text(json.dumps(summary, indent=1) + '\n')

pairs.to_csv(out / 'pairs.tsv', sep='\t', index=False)
print(f'\nwrote {out / "pairs.tsv"} ({len(pairs):,} lines)')
hv_moved = ['changed', 'lost', 'gained', 'other factor']
changed = pairs[(pairs.omop_change != 'same') | pairs.hv_change.isin(hv_moved) | (pairs.unit_old != pairs.unit_new)]
for kind in ('other_concept', 'now_0', 'was_0', 'lost', 'gained'):
    sub = changed[changed.omop_change == kind]
    if len(sub):
        print(f'\n-- OMOP {kind}: {len(sub):,} pairs (top {args.top})')
        print(sub.head(args.top)[['test', 'unit_post_inj', 'unit_new', 'omop_old', 'omop_new', 'hu_old', 'hu_new',
                                  'n_rows']].to_string(index=False))
for kind in hv_moved:
    sub = changed[(changed.omop_change == 'same') & (changed.hv_change == kind)]
    if len(sub):
        print(f'\n-- same OMOP, harmonised value {kind}: {len(sub):,} pairs (top {args.top})')
        print(sub.head(args.top)[['test', 'unit_post_inj', 'unit_new', 'omop_new', 'hu_old', 'hu_new', 'cf_old',
                                  'cf_new', 'n_rows']].to_string(index=False))
sub = pairs[pairs.unit_old.notna() & pairs.unit_new.notna() & (pairs.unit_old != pairs.unit_new)]
print(f'\n-- cleaned unit differs (unit fixes old vs new): {len(sub):,} pairs (top {args.top})')
print(sub.head(args.top)[['test', 'unit_post_inj', 'unit_old', 'unit_new', 'n_rows']].to_string(index=False))

print(f"\n== verdict ({out / 'summary.json'})")
for field in FIELDS:
    if field in changes:
        mark = '  UNEXPECTED' if field in unexpected else ''
        print(f"  {field}: {changes[field]['rows']:,} rows, {len(changes[field]['tests']):,} tests{mark}")
if not changes:
    print('  no changes')
print(f"status: {summary['status']}" + ('' if checked else ' (pass --expect / --expect-tests to check against a plan)'))
if args.json:
    print(json.dumps(summary, indent=1))
raise SystemExit(1 if unexpected else 0)

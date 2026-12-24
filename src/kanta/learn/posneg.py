#!/usr/bin/env python3
"""Tally of the free texts the pos/neg table (pos_text_mapping.tsv) can map, from an engine output parquet.

Reads the engine's main output parquet (not _RELEASE, which has no MEASUREMENT_FREE_TEXT) and writes
pos_text_tally.tsv (in --out, default the current directory), keyed like the table: one row per free text containing
pos, neg (case-insensitive) or "+", whatever the test, with
  TESTS    test names carrying the text, most rows first, at most 5 and only those with >= privacy.MIN_N people of
           their own on it (NA: none). A description: nothing reads it, and it has no counts per test
  COUNT    rows
  Npeople  distinct FINNGENIDs; only texts with Npeople >= privacy.MIN_N
A text with a tab or newline, or starting with a double quote, can't be a table key (the table is tab-separated,
unquoted). A text with a date, phone number, half-masked name... (privacy.PERSONAL) must not reach the public table. Both
are left out and counted in the log.

No comparison with the table here: the /update-posneg skill merges the tally into the committed table.

  python -m kanta.learn.posneg [<engine_output>.parquet] [--out DIR] [--test [N]]
"""
import argparse
import sys
import tempfile
from pathlib import Path

from kanta import privacy
from kanta.runs import add_duckdb_args, duckdb_connect, elapsed_log, input_column, latest_engine_output

DEFAULT_TEST_LINES = 1_000_000
OUT_NAME = "pos_text_tally.tsv"
TOP_TESTS = 5

COLUMNS = ["MEASUREMENT_FREE_TEXT", "TESTS", "COUNT", "Npeople"]
INPUT_COLUMNS = {"f": "FINNGENID", "text": "MEASUREMENT_FREE_TEXT", "test": "TEST_NAME_ABBREVIATION"}

# one row per text x test x person: the only pass over the run
PER_PERSON = r"""create temp table per_person as
select text, coalesce(test, 'NA') as test, f, count(*) as n,
       case when regexp_matches(text, '[\t\r\n]|^"') then 'tab, newline or quote at the start' else {personal} end as bad
from (select {cols} from read_parquet('{src}') {limit})
where f <> 'NA' and text <> 'NA' and regexp_matches(text, 'pos|neg|\+', 'i')
group by all"""

# people counted once per text, whatever the number of tests; a test is named only with enough people of its own
TALLY = """with texts as (
    select text, sum(n)::bigint as n_rows, count(*) as people
    from (select text, f, sum(n) as n from per_person where bad = '' group by text, f)
    group by text having count(*) >= {min_n}),
tests as (
    select text, string_agg(test, '; ' order by n desc, test) as tests
    from (select text, test, n, row_number() over (partition by text order by n desc, test) as k
          from (select text, regexp_replace(test, '[\\t\\r\\n]+', ' ', 'g') as test, sum(n) as n
                from per_person where bad = '' group by text, test having count(*) >= {min_n}))
    where k <= {top}
    group by text)
select text, coalesce(tests, 'NA'), n_rows, people
from texts left join tests using (text) order by n_rows desc, text"""

LEFT_OUT = """select bad, count(*) from (
    select text, bad from (select distinct text, bad, f from per_person where bad <> '')
    group by text, bad having count(*) >= {min_n}) group by bad order by bad"""


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0], epilog=__doc__.split("\n", 2)[2],
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("input", nargs="?", default=latest_engine_output(),
                   help="engine main output parquet (default: the latest run's, now %(default)s)")
    p.add_argument("--out", default=".", help="output folder (default: the current directory)")
    p.add_argument("--test", nargs="?", const=DEFAULT_TEST_LINES, type=int,
                   help=f"only the first N rows (default N {DEFAULT_TEST_LINES:,})")
    add_duckdb_args(p)
    args = p.parse_args(argv)
    if args.input is None:
        sys.exit("no engine run found: pass the engine main output parquet")

    log = elapsed_log()
    log(f"Reading {args.input}" + (f" (first {args.test:,} rows)" if args.test else ""))
    out = Path(args.out) / OUT_NAME
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent, prefix="duckdb_") as spill:
        con = duckdb_connect(args.memory_limit, args.threads, spill)
        src = str(args.input).replace("'", "''")
        names = [r[0] for r in con.sql(f"describe select * from read_parquet('{src}')").fetchall()]
        found = {k: input_column(names, c) for k, c in INPUT_COLUMNS.items()}
        missing = [INPUT_COLUMNS[k] for k, c in found.items() if c is None]
        if missing:
            sys.exit(f"Error: column(s) {', '.join(missing)} not found in {args.input}")
        cols = ", ".join(f'"{c}"::varchar as {k}' for k, c in found.items())
        con.execute(PER_PERSON.format(cols=cols, personal=privacy.personal_sql("text"), src=src, limit=f"limit {args.test}" if args.test else ""))
        rows = con.execute(TALLY.format(min_n=privacy.MIN_N, top=TOP_TESTS)).fetchall()
        left_out = con.execute(LEFT_OUT.format(min_n=privacy.MIN_N)).fetchall()
        con.close()
    for why, n in left_out:
        log(f"{n} text(s) left out: {why}")
    plus = sum("+" in r[0] for r in rows)
    log(f"{len(rows):,} texts of >= {privacy.MIN_N} people ({plus:,} with a '+'), {sum(r[2] for r in rows):,} rows")
    lines = ["\t".join(COLUMNS)] + ["\t".join(map(str, r)) for r in rows]
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    log(f"wrote {out}")


if __name__ == "__main__":
    main()

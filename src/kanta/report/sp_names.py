"""Write kanta_sp_names.tsv: every Service Provider's name and region by the SP rule (kanta.sp), one group-by over an
engine output. The pipeline's sp_names step; the QC portal and region_people read the table.

  python -m kanta.report.sp_names [--input <engine_output>.parquet] [--out DIR] [--memory-limit 12GB]
"""
import argparse
import sys
import time
from pathlib import Path

import duckdb

from kanta import config
from kanta.runs import latest_engine_output
from kanta.sp import OUT_NAME, ORG_MAP, Labels, org_counts, write_tsv

ENGINE_DIR = config.ENGINE_RUNS_DIR


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0],
                                 formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    ap.add_argument("--input", type=Path, default=latest_engine_output(),
                    help="Engine output (or release) parquet with SERVICE_PROVIDER, CODING_SYSTEM_MAP and "
                         "CODING_SYSTEM_MAAKUNTA")
    ap.add_argument("--out", type=Path, default=config.DATA_ROOT / "service-provider" / "region",
                    help="Output directory (kanta_sp_names.tsv)")
    ap.add_argument("--org-map", type=Path, default=ORG_MAP,
                    help="org_codes.tsv.gz (organisation code -> name), to name real OIDs by their organisation code (skipped if missing)")
    ap.add_argument("--region-min", type=float, default=Labels.REGION_MIN,
                    help="Regional rows' share of an SP's rows with an organisation for it to have a region")
    ap.add_argument("--memory-limit", default=None, help="duckdb memory limit, e.g. 12GB")
    args = ap.parse_args()
    if args.input is None:
        raise SystemExit(f"No engine output in {ENGINE_DIR}: pass --input")
    args.out.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    con = duckdb.connect()
    if args.memory_limit:
        con.sql(f"set memory_limit = '{args.memory_limit}'")
    print(f"SP names: counting organisations per service provider in {args.input} ...", file=sys.stderr, flush=True)
    labels = Labels(args.org_map)
    labels.REGION_MIN = args.region_min
    labels.add_orgs(org_counts(con, args.input))
    t = labels.table()
    write_tsv(t, args.out / OUT_NAME)
    after = t["named_after"].value_counts().to_dict()
    print(f"SP names: {len(t):,} service providers ({', '.join(f'{v:,} by {k}' for k, v in after.items())}) "
          f"-> {args.out / OUT_NAME} [{time.time() - t0:.0f}s]", file=sys.stderr)


if __name__ == "__main__":
    main()

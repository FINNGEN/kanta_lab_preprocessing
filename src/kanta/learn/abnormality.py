#!/bin/python3
import argparse
import os
import psutil
import pandas as pd
import numpy as np
import duckdb
from concurrent.futures import ProcessPoolExecutor
from tqdm import tqdm

from kanta import privacy
from kanta.runs import default_threads, latest_engine_output
from kanta.engine import reference_data

# Privacy (the table is committed): a concept is kept only when its rows cover >= privacy.MIN_N people, and a limit
# only when >= privacy.MIN_N people have values at or beyond it (counted during the walk, every row included, labelled
# or not); a limit that fails becomes BELOW (no limit: -inf / inf in the table). The table carries those people counts
# (people, low_people, high_people) so that `python -m kanta.privacy scan` checks them too. pid: a person hash, -1 for
# rows without a person (they count as nobody).
BELOW = privacy.BELOW


def get_high_low_percentiles(df, percentile=5):
    high_keys, low_keys = ['H', 'HH'], ['L', 'LL']
    h_vals = df.loc[df['abnorm'].isin(high_keys), 'value'].values
    l_vals = df.loc[df['abnorm'].isin(low_keys), 'value'].values
    hp = np.percentile(h_vals, percentile) if h_vals.size > 0 else "NA"
    lp = np.percentile(l_vals, 100 - percentile) if l_vals.size > 0 else "NA"
    return str(lp), str(hp)

def return_bound_vectorized(df_sorted, t_hold, n_lines, num_keys, den_keys):
    """(limit, people): the limit as a string ("NA" none found, "<v>*" walk never settled, BELOW too few people at or
    beyond it) and the people at or beyond it (None when there is no limit). Rows tied with the limit further along
    the walk are not counted: the count can only be lower than the true one."""
    subset = df_sorted.head(n_lines)
    if subset.empty: return "NA", None
    vals, abnorm = subset['value'].values, subset['abnorm'].values
    pid = subset['pid'].to_numpy()
    people = np.cumsum(~subset['pid'].duplicated().to_numpy() & (pid >= 0))  # distinct people so far, at each row
    is_num = np.isin(abnorm, num_keys)
    is_den = np.isin(abnorm, den_keys)
    run_num = np.cumsum(is_num)
    run_den = np.cumsum(is_den) + 0.0001
    ratios = run_num / run_den
    meaningful_mask = (abnorm != 'NA')
    bad_indices = np.where((ratios > t_hold) & meaningful_mask)[0]
    meaningful_indices = np.where(meaningful_mask)[0]
    
    is_valid, res_val, at = False, "NA", None
    if meaningful_indices.size > 0:
        is_valid = (ratios[meaningful_indices[-1]] <= t_hold)
        if bad_indices.size > 0: res_val, at = vals[bad_indices[-1]], bad_indices[-1]
    if not is_valid:
        res_val, at = f"{vals[-1]}*", len(vals) - 1
    if at is None:
        return "NA", None
    k = int(people[at])
    return (str(res_val), k) if k >= privacy.MIN_N else (BELOW, None)

def process_group(omop_id, group, args):
    group['abnorm'] = group['abnorm'].fillna('NA')
    total_count = len(group)
    
    # the first query keeps only concepts with >= --min-count people; checked again here (the concept is not listed)
    people = group.loc[group['pid'] >= 0, 'pid'].nunique()
    if people < max(args.min_count, privacy.MIN_N): return None

    n_walk = int(total_count * args.max_walk)
    l_keys, l_den = ['A', 'AA', 'L', 'LL'], ['A', 'AA', 'L', 'LL', 'N', 'H', 'HH']
    h_keys, h_den = ['A', 'AA', 'H', 'HH'], ['A', 'AA', 'H', 'HH', 'N', 'L', 'LL']

    l_sort = group.sort_values(['value', 'abnorm'], ascending=[True, True])
    h_sort = group.sort_values(['value', 'abnorm'], ascending=[False, True])
    
    low = {t: return_bound_vectorized(l_sort, t, n_walk, l_keys, l_den) for t in args.thresholds}
    high = {t: return_bound_vectorized(h_sort, t, n_walk, h_keys, h_den) for t in args.thresholds}
    lp, hp = get_high_low_percentiles(group, args.percentile)

    return {
        'ID': str(omop_id), 'ENTRIES': total_count, 'PEOPLE': people,
        'LOW_EST': {t: v for t, (v, _) in low.items()}, 'HIGH_EST': {t: v for t, (v, _) in high.items()},
        'LOW_PEOPLE': {t: k for t, (_, k) in low.items()}, 'HIGH_PEOPLE': {t: k for t, (_, k) in high.items()},
        'LOW_P': lp, 'HIGH_P': hp, 'COUNTS': group['abnorm'].value_counts().to_dict()
    }

def get_system_config():
    """Dynamically allocate resources based on system capabilities"""
    total_memory = psutil.virtual_memory().total

    # The CPUs this process may use, at most one per 2 GB of RAM (the repo's rule for duckdb)
    threads = default_threads()
    
    # Use 50% of available RAM for DuckDB (leave headroom for OS and other processes)
    memory_limit_gb = int(total_memory * 0.5 / (1024**3))
    memory_limit_gb = max(2, min(memory_limit_gb, 64))  # Clamp between 2GB and 64GB
    
    return threads, memory_limit_gb

def select_threshold(entries, thresholds):
    """Select appropriate threshold based on entry count"""
    if int(entries) > 100000:
        return max(thresholds)  # Use highest threshold (.99)
    else:
        return 0.95  # Use .95 as starter

def main(args):
    # Get dynamic system configuration
    omop_names = reference_data.concept_names(args.map)
    threads, memory_limit_gb = get_system_config()
    print(f"System detected: {psutil.cpu_count()} CPUs, {psutil.virtual_memory().total / (1024**3):.1f}GB RAM")
    print(f"Allocating: {threads} threads, {memory_limit_gb}GB memory")
    print(f"Batch size: {args.batch_size}M rows per batch")
    
    con = duckdb.connect()
    con.execute(f"SET threads = {threads}")
    con.execute(f"PRAGMA memory_limit='{memory_limit_gb}GB'")
    
    # Set temp directory size to available disk space
    temp_dir = os.getcwd()
    disk_usage = psutil.disk_usage(temp_dir)
    available_gb = int(disk_usage.free / (1024**3))
    con.execute(f"SET max_temp_directory_size='{available_gb}GB'")
    con.execute(f"SET temp_directory='{temp_dir}'")
    
    # Only rows that didn't fail QC (QC_PASS: 0 failed, 1 passed, 2 unchecked)
    if args.parquet_file is None:
        raise SystemExit("no engine run found: pass --parquet_file <run>_RELEASE.parquet")
    if args.min_count < privacy.MIN_N:
        raise SystemExit(f"--min-count must be >= {privacy.MIN_N} (people: the table is committed)")
    print(f"Scanning {args.parquet_file} for IDs seen in at least {args.min_count} people (QC_PASS > 0)...")
    
    t_filt = f"AND OMOP_CONCEPT_ID IN (3008486, 3009201, 3027238, 3032333, 3023199, 3020460, 3018572)" if args.test else ""
    
    # IDs seen in >= --min-count people, with their row counts for dynamic batching. People in two stages (one row per
    # ID x person first, a plain group-by that spills; rows without a person count as nobody): no per-group distinct.
    count_query = f"""
        WITH d AS (
            SELECT OMOP_CONCEPT_ID AS c, FINNGENID AS f, COUNT(*) AS n
            FROM read_parquet('{args.parquet_file}')
            WHERE OMOP_CONCEPT_ID IS NOT NULL
              AND MEASUREMENT_VALUE_HARMONIZED IS NOT NULL
              AND QC_PASS > 0
              {t_filt}
            GROUP BY ALL)
        SELECT CAST(c AS INTEGER) as omop_id, SUM(n)::BIGINT as row_count
        FROM d
        GROUP BY c
        HAVING COUNT(f) >= {args.min_count}
        ORDER BY c
    """
    
    all_ids_with_counts = con.execute(count_query).fetchall()
    num_ids = len(all_ids_with_counts)
    
    if num_ids == 0:
        print("No IDs found matching the criteria. Exiting.")
        return

    print(f"Found {num_ids} IDs seen in >= {args.min_count} people to process.")
    
    # Dynamic batching: group IDs until total row count threshold
    max_rows_per_batch = args.batch_size * 1_000_000  # Convert M to rows
    batches = []
    current_batch = []
    current_row_count = 0
    
    for omop_id, row_count in all_ids_with_counts:
        if current_row_count + row_count > max_rows_per_batch and current_batch:
            # Start new batch
            batches.append(current_batch)
            current_batch = [omop_id]
            current_row_count = row_count
        else:
            current_batch.append(omop_id)
            current_row_count += row_count
    
    if current_batch:
        batches.append(current_batch)
    
    print(f"Created {len(batches)} dynamic batches")
    
    results = []
    dropped = 0  # concepts under --min-count people (none: the first query keeps only those with enough)

    # The per-concept walk (process_group) runs in worker processes. A batch's concepts are submitted in order and
    # their results collected in the same order, so the output is the serial one; while the workers walk one batch,
    # duckdb fetches the next (one batch in flight).
    workers = args.workers or default_threads()
    print(f"Per-concept walk: {workers} worker processes")

    def collect(futures):
        nonlocal dropped
        for fut in futures:
            res = fut.result()
            if res:
                results.append(res)
            else:
                dropped += 1

    pool = ProcessPoolExecutor(max_workers=workers)
    in_flight = []
    for batch_idx, batch_ids in tqdm(enumerate(batches), desc="Processing ID batches", total=len(batches), unit="batch"):
        id_list = ','.join(map(str, batch_ids))
        
        # Fetch only this batch of IDs. pid breaks the ties of the sort: the people counted at or beyond a limit depend
        # on the order of the rows tied with it, which duckdb leaves to its threads otherwise.
        batch_query = f"""
            SELECT 
                CAST(OMOP_CONCEPT_ID AS INTEGER) as omop_id,
                CAST(MEASUREMENT_VALUE_HARMONIZED AS DOUBLE) as value,
                CAST(TEST_OUTCOME AS VARCHAR) as abnorm,
                CASE WHEN FINNGENID IS NULL THEN -1 ELSE (hash(FINNGENID) >> 1)::BIGINT END as pid
            FROM read_parquet('{args.parquet_file}')
            WHERE OMOP_CONCEPT_ID IN ({id_list})
              AND MEASUREMENT_VALUE_HARMONIZED IS NOT NULL
              AND QC_PASS > 0
            ORDER BY OMOP_CONCEPT_ID, value, pid
        """
        
        df_batch = con.execute(batch_query).df()

        # Submit this batch's groups, then wait for the previous batch's
        submitted = [pool.submit(process_group, omop_id, group.drop(columns=['omop_id']), args)
                     for omop_id, group in df_batch.groupby('omop_id')]
        del df_batch
        collect(in_flight)
        in_flight = submitted
    collect(in_flight)
    pool.shutdown()
    print(f"{len(results):,} concepts kept, {dropped:,} dropped by the people check in the walk (expected 0)")
    
    # Most-measured OMOP IDs first (ties by numeric ID), so `head` shows the most relevant ones
    results.sort(key=lambda r: (-r['ENTRIES'], int(r['ID'])))

    # --- SAVE DETAILED TSV (--ab_ranges) ---
    with open(args.ab_ranges, 'wt') as f:
        # Build header dynamically based on thresholds
        threshold_cols = []
        for t in sorted(args.thresholds):
            threshold_cols.append(f'LOWER_{t}')
        for t in sorted(args.thresholds):
            threshold_cols.append(f'UPPER_{t}')
        
        header = ['ID'] + threshold_cols + ['LOW_5', 'HIGH_95', 'ENTRIES', 'COUNTS', 'NAME']
        f.write('\t'.join(header) + '\n')
        
        for r in results:
            row_data = [r['ID']]
            
            # Add LOWER estimates for each threshold
            for t in sorted(args.thresholds):
                val = r['LOW_EST'][t]
                # NA / BELOW as they are, remove asterisks
                if val in ("NA", BELOW):
                    row_data.append(val)
                else:
                    row_data.append(str(float(val.replace('*', ''))))
            
            # Add UPPER estimates for each threshold
            for t in sorted(args.thresholds):
                val = r['HIGH_EST'][t]
                # NA / BELOW as they are, remove asterisks
                if val in ("NA", BELOW):
                    row_data.append(val)
                else:
                    row_data.append(str(float(val.replace('*', ''))))
            
            # Add percentile bounds
            row_data.append(r['LOW_P'])
            row_data.append(r['HIGH_P'])
            
            # Add entries count
            row_data.append(str(r['ENTRIES']))
            
            # Add counts dictionary as string
            row_data.append(str(r['COUNTS']))

            row_data.append(omop_names.get(r['ID'], 'NA'))
            
            f.write('\t'.join(row_data) + '\n')
    
    # --- SAVE SIMPLIFIED TSV (--ab_table) ---
    # people: the concept's; low_people / high_people: at or beyond the limit (empty when there is no limit). All
    # >= privacy.MIN_N, so `python -m kanta.privacy scan` can check the committed table.
    n_below = {'low': 0, 'high': 0}
    with open(args.ab_table, 'wt') as f:
        f.write('\t'.join(['ID', 'LOW_LIMIT', 'HIGH_LIMIT', 'LOW_PROBLEM', 'HIGH_PROBLEM',
                           'people', 'low_people', 'high_people', 'NAME']) + '\n')
        
        for r in results:
            entries = r['ENTRIES']
            # Select threshold based on entry count: the highest (.99) above 100k entries, else .95
            selected_threshold = max(args.thresholds) if entries > 100000 else 0.95

            def pick(est, ppl):
                """(limit, people) at the selected threshold; for smaller datasets .99 when .95 is problematic and
                .99 is not (a .99 under the people threshold is taken like a .99 "NA": no limit on that side)."""
                v, k = est[selected_threshold], ppl[selected_threshold]
                if entries <= 100000 and '*' in v:
                    t2 = max(args.thresholds)
                    v2 = est.get(t2, v)
                    if '*' not in v2:
                        v, k = v2, ppl.get(t2)
                return v, k

            sides = {}
            for side, inf in (('low', -np.inf), ('high', np.inf)):
                v, k = pick(r[f'{side.upper()}_EST'], r[f'{side.upper()}_PEOPLE'])
                n_below[side] += v == BELOW
                none = v in ("NA", BELOW)  # no limit: +/- inf
                sides[side] = (inf if none else float(v.replace('*', '')), 1 if '*' in v else 0, '' if none else k)
            (low_res, low_problem, low_k), (high_res, high_problem, high_k) = sides['low'], sides['high']
            
            row = [r['ID'], low_res, high_res, low_problem, high_problem, r['PEOPLE'], low_k, high_k,
                   omop_names.get(r['ID'], 'NA')]
            f.write('\t'.join(map(str, row)) + '\n')
    print(f"Limits set to none (fewer than {privacy.MIN_N} people at or beyond them): "
          f"{n_below['low']:,} low, {n_below['high']:,} high")
            
    print(f"\nDone. {len(results)} IDs processed.")
    print(f"Simplified results saved to {args.ab_table}.")
    print(f"Detailed results saved to {args.ab_ranges}.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Estimate abnormality bounds from medical measurement data")
    parser.add_argument('--parquet_file', default=latest_engine_output(suffix="_RELEASE"),
                        help="Engine release parquet (OMOP_CONCEPT_ID, MEASUREMENT_VALUE_HARMONIZED, TEST_OUTCOME, "
                             "QC_PASS, FINNGENID) (default: the latest run's, now %(default)s)")
    parser.add_argument('--ab_table', default="abnormality_estimation.table.tsv",
                        help="Filename for simplified results (default: abnormality_estimation.table.tsv)")
    parser.add_argument('--ab_ranges', default="abnormality_estimation.txt",
                        help="Filename for detailed results (default: abnormality_estimation.txt)")
    parser.add_argument('--min-count', default=privacy.MIN_N, type=int,
                        help=f"Minimum number of people per ID, >= {privacy.MIN_N} (default: {privacy.MIN_N})")
    parser.add_argument('--percentile', default=5, type=int,
                        help="Percentile for bounds calculation (default: 5)")
    parser.add_argument('--max-walk', default=.5, type=float,
                        help="Maximum walk parameter (default: 0.5)")
    parser.add_argument('--batch-size', default=10, type=int, 
                        help="Max rows per batch in millions (default: 10M)")
    parser.add_argument('--thresholds', default=[0.9, 0.95, 0.99], nargs='*', type=float,
                        help="Thresholds for estimation (default: 0.9 0.95 0.99)")
    parser.add_argument('--map', default=None,
                        help="harmonisationTable.tsv for OMOP concept names (default: the engine's harmonisation table)")
    parser.add_argument("--test", action='store_true', help="Run in test mode with limited IDs")
    parser.add_argument("--workers", type=int, default=0,
                        help="Worker processes for the per-concept walk (default: the CPUs, at most one per 2 GB of "
                             f"RAM; here {default_threads()})")
    main(parser.parse_args())

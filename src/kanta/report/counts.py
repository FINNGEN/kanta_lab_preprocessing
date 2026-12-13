"""Per-OMOP counts of an engine release, and comparisons between releases.

  python -m kanta.report.counts compare --new <new>_RELEASE.parquet --old <old>_RELEASE.parquet   (the WDL's release_counts)
  python -m kanta.report.counts count <release>.parquet -c COLS [-b COLS] [-t COLS] [-a NAME=COL1|COL2] -o DIR

compare:Compare two releases' per-OMOP counts: ratio new / old per column, histograms, appeared / disappeared OMOP IDs.

--new / --old take a `count` TSV, or a _RELEASE.parquet: its counts table is then made first with `count` (the
columns below), as new_/old_<parquet name>_omop_analysis.tsv in the current folder, and reused while it is newer than the
parquet (--force to recount).
"""
import argparse
import os
import sys
from pathlib import Path

import duckdb
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from kanta.engine import reference_data

def analyze_omop_data(file_path, columns, binary_columns, output_folder, test_mode=False, top_n=None, prefix="", true_columns=(),
                      any_columns=()):
    """
    Analyze non-NA entries for specified columns broken down by OMOP ID.

    Args:
        file_path: Path to the Parquet file
        columns: List of column names to analyze for non-NA counts
        binary_columns: List of binary column names to analyze for count of 0s
        true_columns: List of boolean column names to analyze for count of TRUE values
        any_columns: List of (name, [columns]) pairs to count the rows where at least one of the columns is non-NA
        output_folder: Folder to save output markdown file
        test_mode: If True, only analyze top 5 OMOP IDs and first 10k rows
        top_n: If provided, only analyze top N OMOP IDs by count

    A column missing from the input (e.g. one an older release doesn't have yet) is counted as all missing, so two
    releases' tables keep the same columns for `compare`.
    """
    # Connect to DuckDB
    con = duckdb.connect()

    # Default OMOP ID column name
    omop_column = 'OMOP_CONCEPT_ID'

    # Create a view with optional row limit for test mode
    if test_mode:
        print("Running in TEST MODE: analyzing first 10,000 rows and top 5 OMOP IDs")
        con.execute(f"CREATE VIEW data_view AS SELECT * FROM '{file_path}' LIMIT 10000")
    else:
        con.execute(f"CREATE VIEW data_view AS SELECT * FROM '{file_path}'")

    # Get total row count
    total_rows = con.execute("SELECT COUNT(*) FROM data_view").fetchone()[0]

    present = {r[0] for r in con.execute("DESCRIBE data_view").fetchall()}
    missing = sorted({c for c in [*columns, *binary_columns, *true_columns, *(c for _, cs in any_columns for c in cs)] if c not in present})
    if missing:
        print(f"Not in {file_path}, counted as all missing: {', '.join(missing)}")
    ref = lambda col: f'"{col}"' if col in present else 'NULL'

    # The measures, in output order: (header, SQL count)
    measures = (
        [(f"{col.upper()}_COUNT", f'COUNT(CASE WHEN {ref(col)} IS NOT NULL THEN 1 END)') for col in columns]
        + [(f"{col.upper()}_ZEROS", f'COUNT(CASE WHEN {ref(col)} = 0 THEN 1 END)') for col in binary_columns]
        + [(f"{col.upper()}_TRUES", f'COUNT(CASE WHEN {ref(col)}::BOOLEAN THEN 1 END)') for col in true_columns]
        + [(f"{name.upper()}_ANY_COUNT", f"COUNT(CASE WHEN {' OR '.join(f'{ref(c)} IS NOT NULL' for c in cols)} THEN 1 END)")
           for name, cols in any_columns]
    )
    headers = [h for h, _ in measures]
    clauses = [f"{sql} as m{i}" for i, (_, sql) in enumerate(measures)]

    # Build the main query
    print("Building aggregation query...")
    main_query = f"""
    SELECT {', '.join([omop_column, 'COUNT(DISTINCT finngenid) as finngenid_count', 'COUNT(*) as row_count'] + clauses)}
    FROM data_view
    WHERE {omop_column} IS NOT NULL
    GROUP BY {omop_column}
    ORDER BY row_count DESC
    """

    print("Executing aggregation query...")
    results = con.execute(main_query).fetchall()

    # Apply limits if needed
    if test_mode:
        results = results[:5]
        print("Limited to top 5 OMOP IDs (test mode)")
    elif top_n is not None:
        results = results[:top_n]
        print(f"Limited to top {top_n} OMOP IDs")

    print(f"Found {len(results)} OMOP IDs to analyze")

    # Calculate overall statistics (ALL row)
    print("Calculating overall statistics...")
    overall = con.execute(f"""
    SELECT {', '.join(['COUNT(DISTINCT finngenid) as finngenid_count'] + clauses)}
    FROM data_view
    WHERE finngenid IS NOT NULL
    """).fetchone()

    # Rows of the table: name, people, then one count per measure
    rows = [("ALL", overall[0], list(overall[1:]))] + [(str(r[0]), r[1], list(r[3:])) for r in results]

    # Create output markdown
    output = "## Non-NA Entry Analysis by OMOP ID\n\n"
    output += f"**Total rows analyzed:** {total_rows:,}\n"
    output += f"**Columns analyzed (non-NA count):** {', '.join(columns)}\n"
    if binary_columns:
        output += f"**Binary columns analyzed (count of 0s):** {', '.join(binary_columns)}\n"
    if true_columns:
        output += f"**Boolean columns analyzed (count of TRUE):** {', '.join(true_columns)}\n"
    if any_columns:
        output += f"**At least one non-NA:** {', '.join(f'{n}: ' + ' or '.join(cs) for n, cs in any_columns)}\n"
    if missing:
        output += f"**Not in the input (counted as missing):** {', '.join(missing)}\n"
    if test_mode:
        output += "**Mode:** TEST (10k rows, top 5 OMOP IDs)\n"
    elif top_n is not None:
        output += f"**Limit:** Top {top_n} OMOP IDs by count\n"
    output += "\n"

    name_width = max(len("NAME"), max((len(r[0]) for r in rows[1:]), default=10))
    id_width = max(len("FINNGENID"), 10)
    widths = [max(len(h), 10) for h in headers]
    line = lambda parts: "| " + " | ".join(parts) + " |\n"
    output += line(["NAME".ljust(name_width), "FINNGENID".rjust(id_width)] + [h.rjust(w) for h, w in zip(headers, widths)])
    output += line(["-" * name_width, "-" * id_width] + ["-" * w for w in widths])
    for name, people, counts in rows:
        output += line([name.ljust(name_width), f"{people:,}".rjust(id_width)] + [f"{n:,}".rjust(w) for n, w in zip(counts, widths)])

    # Save markdown output to file
    os.makedirs(output_folder, exist_ok=True)
    mode_suffix = "_test" if test_mode else ""
    output_file = os.path.join(output_folder, f"{prefix}_omop_analysis{mode_suffix}.md")
    with open(output_file, 'w') as f:
        f.write(output)
    print(f"\nAnalysis complete! Markdown output saved to: {output_file}")

    # Create TSV output
    tsv_file = os.path.join(output_folder, f"{prefix}_omop_analysis{mode_suffix}.tsv")
    with open(tsv_file, 'w') as f:
        f.write("\t".join(["NAME", "FINNGENID"] + headers) + "\n")
        for name, people, counts in rows:
            f.write("\t".join([name, str(people)] + [str(n) for n in counts]) + "\n")
    print(f"TSV output saved to: {tsv_file}")

    # Close connection
    con.close()


def count_main(argv=None):
    """`count`: one parquet's per-OMOP counts (the columns given)."""
    parser = argparse.ArgumentParser(
        prog='python -m kanta.report.counts count',
        description='Analyze non-NA entries and binary traits by OMOP ID from Parquet files',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
        Examples:
        # Basic usage with regular columns only
        python -m kanta.report.counts count data.parquet -c measurement_value,finngenid -o ./output
        
        # With binary columns
        python -m kanta.report.counts count data.parquet -c measurement_value,finngenid -b trait1,trait2 -o ./output
        
        # Analyze only top 10 OMOP IDs
        python -m kanta.report.counts count data.parquet -c measurement_value -b trait1 -o ./output --top-n 10
        
  # Test mode (first 10k rows, top 5 OMOP IDs)
        python -m kanta.report.counts count data.parquet -c measurement_value -b trait1 -o ./output --test
        
        # With custom prefix
        python -m kanta.report.counts count data.parquet -c measurement_value -b trait1 -o ./output -p kanta
        """
    )
    
    parser.add_argument('parquet_file', 
                        help='Path to the Parquet file')
    parser.add_argument('-c', '--columns', 
                        required=True,
                        help='Comma-separated list of columns to analyze for non-NA counts (e.g., measurement_value,finngenid)')
    parser.add_argument('-b', '--binary-columns', 
                        default='',
                        help='Comma-separated list of binary columns to analyze for count of 0s (optional)')
    parser.add_argument('-t', '--true-columns',
                        default='',
                        help='Comma-separated list of boolean columns to analyze for count of TRUE values (optional)')
    parser.add_argument('-a', '--any-columns',
                        default='',
                        help='Comma-separated NAME=COL1|COL2 groups: count the rows where at least one column is non-NA, as NAME_ANY_COUNT '
                             '(optional; e.g. REFERENCE_RANGE=REFERENCE_RANGE_LOW_VALUE|REFERENCE_RANGE_HIGH_VALUE)')
    parser.add_argument('-o', '--output', 
                        required=True,
                        help='Output folder for results')
    parser.add_argument('-p', '--prefix', 
                        default="kanta",
                        help='Output prefix (default: kanta)')
    parser.add_argument('--test', 
                        action='store_true',
                        help='Run in test mode (first 10k rows, top 5 OMOP IDs)')
    parser.add_argument('--top-n', 
                        type=int, 
                        metavar='N',
                        help='Analyze only the top N OMOP IDs by count')
    
    args = parser.parse_args(argv)
    
    # Parse column lists
    columns = [col.strip() for col in args.columns.split(',') if col.strip()]
    binary_columns = [col.strip() for col in args.binary_columns.split(',') if col.strip()]
    true_columns = [col.strip() for col in args.true_columns.split(',') if col.strip()]
    any_columns = [x.strip().split('=', 1) for x in args.any_columns.split(',') if x.strip()]
    if any(len(g) != 2 for g in any_columns):
        parser.error("-a/--any-columns takes NAME=COL1|COL2 groups")
    any_columns = [(name, [c.strip() for c in cols.split('|') if c.strip()]) for name, cols in any_columns]
    
    if not columns:
        parser.error("At least one column must be specified with -c/--columns")
    
    analyze_omop_data(
        args.parquet_file, 
        columns, 
        binary_columns, 
        args.output, 
        args.test, 
        args.top_n,
        args.prefix,
        true_columns,
        any_columns
    )


# What a parquet is counted on (count -c / -b / -a): values, outcomes, failed QC, rows with a reference limit
COUNT_COLUMNS = ['MEASUREMENT_VALUE_CLEANED', 'MEASUREMENT_UNIT_CLEANED', 'MEASUREMENT_VALUE_HARMONIZED', 'TEST_OUTCOME',
                 'TEST_OUTCOME_IMPUTED']
ZERO_COLUMNS = ['QC_PASS']
ANY_COLUMNS = [('REFERENCE_RANGE', ['REFERENCE_RANGE_LOW_VALUE', 'REFERENCE_RANGE_HIGH_VALUE'])]  # lower or upper (or both)


def counts_table(path, role, force=False):
    """A counts TSV as given, or the one made from a parquet (kept as <role>_<name>_omop_analysis.tsv, so two releases
    with the same file name don't share it; reused when newer)."""
    path = Path(path)
    if path.suffix != '.parquet':
        return path
    tsv = Path(f"{role}_{path.stem}_omop_analysis.tsv")
    if not force and tsv.exists() and tsv.stat().st_mtime >= path.stat().st_mtime:
        print(f"Reusing {tsv} (newer than {path.name}; --force to recount)")
    else:
        print(f"Counting {path} -> {tsv}")
        analyze_omop_data(str(path), COUNT_COLUMNS, ZERO_COLUMNS, '.', prefix=f"{role}_{path.stem}", any_columns=ANY_COLUMNS)
    return tsv


def compare_main(argv=None):
    """`compare`: two releases' counts (each counted first when a parquet), and how they changed."""
    parser = argparse.ArgumentParser(prog="python -m kanta.report.counts compare",
                                     description="Analyze relative changes between two data versions.")
    # File Inputs
    parser.add_argument("--new", required=True, help="The new version: a `count` TSV, or a _RELEASE.parquet (counted first)")
    parser.add_argument("--old", required=True, help="The old version: a `count` TSV, or a _RELEASE.parquet (counted first)")
    parser.add_argument("--force", action="store_true", help="Recount a parquet even when its counts table is up to date")
    parser.add_argument("--names", default=None,
                        help="harmonisationTable.tsv for OMOP concept names (default: the engine's harmonisation table)")
    
    # Suffix/Naming Options
    parser.add_argument("--new_suffix", default='_new', help="Suffix for new version columns")
    parser.add_argument("--old_suffix", default='_old', help="Suffix for old version columns")
    
    # Output Options
    parser.add_argument("--out_tsv", default='relative_change.tsv', help="Output filename for TSV data")
    parser.add_argument("--out_img", default='relative_change_histograms.png', help="Output filename for the plots")
    parser.add_argument("--out_disappeared", default='disappeared_omop_ids.tsv', help="Output filename for disappeared IDs")
    parser.add_argument("--out_appeared", default='appeared_omop_ids.tsv', help="Output filename for appeared IDs")
    
    args = parser.parse_args(argv)

    # 1. Load data (counting a parquet first)
    args.new, args.old = counts_table(args.new, 'new', args.force), counts_table(args.old, 'old', args.force)
    print("Loading files...")
    new_ver = pd.read_csv(args.new, sep='\t')
    old_ver = pd.read_csv(args.old, sep='\t')
    new_ver['NAME'] = new_ver['NAME'].astype(str)
    old_ver['NAME'] = old_ver['NAME'].astype(str)

    try:
        names = pd.DataFrame(list(reference_data.concept_names(args.names).items()), columns=['NAME', 'conceptName'])
    except Exception as e:
        print(f"Warning: no concept names ({e}). Proceeding without them.")
        names = pd.DataFrame(columns=['NAME', 'conceptName'])

    # 2. Identify disappeared and appeared OMOP IDs
    print("\nAnalyzing OMOP ID changes...")
    old_ids = set(old_ver['NAME'].astype(str))
    new_ids = set(new_ver['NAME'].astype(str))
    
    disappeared_ids = sorted(old_ids - new_ids)
    appeared_ids = sorted(new_ids - old_ids)
    
    print(f"Old version OMOP IDs: {len(old_ids):,}")
    print(f"New version OMOP IDs: {len(new_ids):,}")
    print(f"Disappeared IDs (in old, not in new): {len(disappeared_ids):,}")
    print(f"Appeared IDs (in new, not in old): {len(appeared_ids):,}")
    
    # Save disappeared IDs
    disappeared_df = pd.DataFrame({'NAME': disappeared_ids})
    disappeared_df.to_csv(args.out_disappeared, sep='\t', index=False)
    print(f"Disappeared IDs saved to: {args.out_disappeared}")
    
    # Save appeared IDs
    appeared_df = pd.DataFrame({'NAME': appeared_ids})
    appeared_df.to_csv(args.out_appeared, sep='\t', index=False)
    print(f"Appeared IDs saved to: {args.out_appeared}")

    # 3. Merging
    print("\nMerging data for analysis...")
    m = new_ver.merge(old_ver, on='NAME', how='left', suffixes=(args.new_suffix, args.old_suffix))
    m = m.merge(names[['NAME', 'conceptName']], on='NAME', how='left')
    
    # Identify numeric columns for analysis
    cols = [c for c in new_ver.columns if c != 'NAME']

    # 4. Calculate Global Growth Factor (A)
    total_new_sum = new_ver[cols].sum().sum()
    total_old_sum = old_ver[cols].sum().sum()
    A = total_new_sum / total_old_sum if total_old_sum != 0 else 1.0
    print(f"Global Growth Factor (Total New / Total Old): {A:.4f}")

    # 5. Generate Output Table
    print("Generating output table...")
    out = {'NAME': m['NAME']}
    
    for col in cols:
        new_col, old_col = f'{col}{args.new_suffix}', f'{col}{args.old_suffix}'
        
        # Keep the absolute count from the new data (aliased as column_COUNT)
        out[f'{col}_COUNT'] = m[new_col]
        
        # Calculate relative change ratio (aliased as column_RATIO)
        out[f'{col}_RATIO'] = np.where(
            (m[old_col].notna()) & (m[old_col] != 0),
            (m[new_col] / m[old_col]).round(3),
            np.nan
        )
    
    out['conceptName'] = m['conceptName']
    df_out = pd.DataFrame(out)
    df_out.to_csv(args.out_tsv, sep='\t', index=False, na_rep='NA')

    # 6. Visualization
    print("Generating plots...")
    fig, axes = plt.subplots(len(cols), 2, figsize=(16, 6 * len(cols)))
    if len(cols) == 1:
        axes = axes.reshape(1, 2)

    for i, col in enumerate(cols):
        new_vals = m[f'{col}{args.new_suffix}'].fillna(0)
        old_vals = m[f'{col}{args.old_suffix}'].fillna(0)
        # Use the ratio column we just created in the output dataframe
        rel_change = df_out[f'{col}_RATIO'].dropna().astype(float)
        
        # --- Left: Histogram (Zoomed [0, 2]) ---
        ax_hist = axes[i, 0]
        # OMOP IDs of the new release whose count in this column went from 0 (incl. new IDs) to > 0, or from > 0 to 0:
        # no ratio, so not in the histogram; in the scatter on the axes, coloured. IDs gone from the new release are
        # in the box at the top.
        omop = (m['NAME'] != 'ALL').to_numpy()
        from_zero = omop & (old_vals == 0).to_numpy() & (new_vals > 0).to_numpy()
        to_zero = omop & (old_vals > 0).to_numpy() & (new_vals == 0).to_numpy()
        stats = f'from 0: {from_zero.sum():,}\nto 0: {to_zero.sum():,}'
        if not rel_change.empty:
            zoomed_data = rel_change[(rel_change >= 0) & (rel_change <= 2)]
            outliers_count = (rel_change > 2).sum()

            ax_hist.hist(zoomed_data, bins=50, range=(0, 2), edgecolor='black', alpha=0.7)
            ax_hist.axvline(x=1.0, color='red', linestyle='--', label='No change (1.0)')
            ax_hist.set_xlabel('Relative Change Ratio')
            ax_hist.set_ylabel('Frequency')
            ax_hist.legend()

            stats = (f'Mean: {rel_change.mean():.3f}\n'
                     f'Median: {rel_change.median():.3f}\n'
                     f'N (total): {len(rel_change)}\n'
                     f'N > 2.0: {outliers_count}\n' + stats)
        ax_hist.set_title(f'{col} - Ratio Distribution [0, 2]')
        ax_hist.text(0.95, 0.95, stats, transform=ax_hist.transAxes, verticalalignment='top',
                     horizontalalignment='right', bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.5))

        # --- Right: Scatter Plot (Old vs New Counts) ---
        ax_scatter = axes[i, 1]
        rest = ~(from_zero | to_zero)
        ax_scatter.scatter(old_vals[rest], new_vals[rest], alpha=0.4, s=15)
        ax_scatter.scatter(old_vals[from_zero], new_vals[from_zero], alpha=0.8, s=25, color='tab:orange',
                           label=f'from 0 ({from_zero.sum():,})')
        ax_scatter.scatter(old_vals[to_zero], new_vals[to_zero], alpha=0.8, s=25, color='tab:purple',
                           label=f'to 0 ({to_zero.sum():,})')
        
        # Reference Lines
        max_val = max(old_vals.max(), new_vals.max())
        line_x = np.array([0, max_val])
        
        ax_scatter.plot(line_x, line_x, color='red', linestyle='--', label='y = x (Constant)')
        ax_scatter.plot(line_x, A * line_x, color='green', linestyle=':', linewidth=2, label=f'y = {A:.3f}x (Global Avg)')
        
        ax_scatter.set_title(f'{col} - Count Comparison')
        ax_scatter.set_xlabel(f'Old Count ({args.old_suffix})')
        ax_scatter.set_ylabel(f'New Count ({args.new_suffix})')
        ax_scatter.legend()
        
        if max_val > 1000:
            ax_scatter.set_xscale('symlog')
            ax_scatter.set_yscale('symlog')
        ax_scatter.grid(True, alpha=0.3)

    # OMOP IDs that appeared / disappeared, in a box above the plots ('ALL' is the total row, not an OMOP ID)
    ids = lambda s: {x for x in s if x != 'ALL'}
    fig.text(0.99, 0.995, f"OMOP IDs: {len(ids(old_ids)):,} old, {len(ids(new_ids)):,} new\n"
                          f"appeared: {len(ids(appeared_ids)):,}   disappeared: {len(ids(disappeared_ids)):,}",
             ha='right', va='top', fontsize=14, bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.5))
    plt.tight_layout(rect=(0, 0, 1, 1 - 0.6 / fig.get_figheight()))  # room for the box
    plt.savefig(args.out_img, dpi=300, bbox_inches='tight')
    print(f"\nDone! Results saved to:")
    print(f"  - {args.out_tsv}")
    print(f"  - {args.out_img}")
    print(f"  - {args.out_disappeared}")
    print(f"  - {args.out_appeared}")


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "count":
        return count_main(argv[1:])
    if argv and argv[0] == "compare":
        argv = argv[1:]
    if not argv or argv[0] in ("-h", "--help") and len(argv) == 1:
        print(__doc__)
        if not argv:
            return 2
    return compare_main(argv)


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Check that a synthetic set reproduces the summaries it was built from.

Compares the published summaries (the generator's input, default scripts/summaries/results/) with summaries.py run on
the engine output of the synthetic set, per (TEST_NAME, MEASUREMENT_UNIT) in both:

  coverage            real pairs that come out of the synthetic engine run with more than 5 people
  records per person  synthetic / real n_records / n_subjects
  outcome mix         total variation distance (0 = same shares, 1 = disjoint) of TEST_OUTCOME shares, no outcome
                      included (shares of the pair's summaryTest records)
  value source mix    the same for value_source (Source / Extracted / QCOut / no value)
  deciles             median |synthetic - real| / (real P90 - P10) over the nine deciles

Each is reported by synthetic size of the pair (rows), since small pairs are noisy by construction.

    python3 scripts/synthetic/check_coherence.py --synthetic /mnt/disks/data/claude/synthetic_v2/summaries
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd

REPO = Path(__file__).resolve().parents[2]
KEY = ['TEST_NAME', 'MEASUREMENT_UNIT']


def read(d, name):
    return pd.read_csv(Path(d) / f'summary{name}.tsv', sep='\t', dtype=str, keep_default_na=False)


def shares(df, cat, ncol, totals):
    """(pair) -> {category: share of the pair's records}, plus '<none>' for the records in no category."""
    out = {}
    for k, g in df.groupby(KEY, sort=False):
        tot = totals.get(k)
        if not tot:
            continue
        sh = dict(zip(g[cat], g[ncol].astype(float) / tot))
        sh['<none>'] = max(0.0, 1 - sum(sh.values()))
        out[k] = sh
    return out


def tvd(a, b):
    keys = set(a) | set(b)
    return 0.5 * sum(abs(a.get(c, 0.0) - b.get(c, 0.0)) for c in keys)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], epilog=__doc__.split('\n', 1)[1],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--real', type=Path, default=REPO / 'scripts' / 'summaries' / 'results',
                    help='Summaries the set was built from (default: scripts/summaries/results)')
    ap.add_argument('--synthetic', type=Path, required=True, help='summaries.py output on the synthetic engine run')
    args = ap.parse_args()

    real_t, syn_t = read(args.real, 'Test'), read(args.synthetic, 'Test')
    tot_r = {tuple(k): float(n) for *k, n in real_t[KEY + ['n_records']].itertuples(index=False)}
    tot_s = {tuple(k): float(n) for *k, n in syn_t[KEY + ['n_records']].itertuples(index=False)}
    ppl_r = {tuple(k): float(n) for *k, n in real_t[KEY + ['n_subjects']].itertuples(index=False)}
    ppl_s = {tuple(k): float(n) for *k, n in syn_t[KEY + ['n_subjects']].itertuples(index=False)}
    both = [k for k in tot_r if k in tot_s]
    print(f'pairs: real {len(tot_r):,}, synthetic {len(tot_s):,}, in both {len(both):,} '
          f'({len(both) / len(tot_r):.1%} of the real ones)')

    rows = pd.DataFrame({'TEST_NAME': [k[0] for k in both], 'MEASUREMENT_UNIT': [k[1] for k in both],
                         'syn_rows': [tot_s[k] for k in both]})
    rows['rpp_ratio'] = [(tot_s[k] / ppl_s[k]) / (tot_r[k] / ppl_r[k]) for k in both]

    for name, cat, ncol, label in [('Outcomes', 'TEST_OUTCOME', 'n_TEST_OUTCOME', 'outcome_tvd'),
                                   ('ValuesSource', 'value_source', 'n_records', 'value_source_tvd')]:
        sr, ss = shares(read(args.real, name), cat, ncol, tot_r), shares(read(args.synthetic, name), cat, ncol, tot_s)
        rows[label] = [tvd(sr[k], ss[k]) if k in sr and k in ss else np.nan for k in both]

    vr, vs = read(args.real, 'Values'), read(args.synthetic, 'Values')
    dec = {}
    for (k, g) in vr.groupby(KEY, sort=False):
        dec[tuple(k)] = g.sort_values('decile')['decile_MEASUREMENT_VALUE'].astype(float).to_numpy()
    err = {}
    for (k, g) in vs.groupby(KEY, sort=False):
        k = tuple(k)
        if k in dec and len(dec[k]) == 9:
            d_r, d_s = dec[k], g.sort_values('decile')['decile_MEASUREMENT_VALUE'].astype(float).to_numpy()
            spread = d_r[-1] - d_r[0]
            if len(d_s) == 9 and spread > 0:
                err[k] = float(np.median(np.abs(d_s - d_r)) / spread)
    rows['decile_err'] = [err.get(k, np.nan) for k in both]

    rows['size'] = pd.cut(rows['syn_rows'], [0, 20, 50, 200, 1000, np.inf],
                          labels=['<=20', '21-50', '51-200', '201-1000', '>1000'])
    summary = rows.groupby('size', observed=True).agg(
        pairs=('syn_rows', 'size'),
        rpp_ratio_median=('rpp_ratio', 'median'),
        outcome_tvd_median=('outcome_tvd', 'median'), outcome_pairs=('outcome_tvd', 'count'),
        value_source_tvd_median=('value_source_tvd', 'median'),
        decile_err_median=('decile_err', 'median'), decile_pairs=('decile_err', 'count'))
    pd.set_option('display.width', 200)
    print('\nBy synthetic size of the pair (medians; tvd 0 = same mix; decile_err in units of the real P10-P90 spread):')
    print(summary.round(3).to_string())
    worst = rows[rows['syn_rows'] > 200].sort_values('outcome_tvd', ascending=False).head(10)
    print('\nLargest outcome-mix differences among pairs with > 200 synthetic rows:')
    print(worst[KEY + ['syn_rows', 'outcome_tvd', 'value_source_tvd', 'decile_err']].round(3).to_string(index=False))


if __name__ == '__main__':
    main()

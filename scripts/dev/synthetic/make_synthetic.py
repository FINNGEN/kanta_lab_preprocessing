#!/usr/bin/env python3
"""Build a synthetic Kanta lab dataset (raw intake format) from the published aggregate summaries.

Two sizes, for two uses (with the golden tests in tests/ for the basic behaviour):
  --sizing log (default)  the small set, for quick validation of an engine change: --rows-min..--rows-max rows per pair
                          on a log scale, ~400k rows, in /mnt/disks/data/kanta/synthetic
  --sizing scaled         the full set, for big changes: rows scaled from each pair's real record count, the first
                          --knee records at --scale-low and the rest at --scale-high, at least --rows-min (e.g. 3,000
                          real records -> 300 rows, 11.8M -> 40k rows; ~3.4M rows in all), in
                          /mnt/disks/data/kanta/synthetic_full The harmonisation table's (TEST_NAME, MEASUREMENT_UNIT) keys
missing from the summaries get --rows-min rows, so every table row the engine could hit gets exercised. People per
pair follow the pair's real records per person; people are drawn from one pool with a per-person activity weight,
so the same (busy) people recur across tests. Each pair's categories (value present / extracted, unit injected,
reference range, outcome, sex-age bin) are split by count in the real proportions, not drawn row by row, so the
synthetic summaries reproduce the published ones and rare categories stay rare. The aggregates drive each pair's
shape:

  summaryValues        value distribution (inverse CDF through the deciles)
  summaryValuesSource  share of rows with a value, and the share given only in free text (extracted)
  summaryUnitSource    share of rows whose unit came from primary injection -> written with no unit
  summaryOutcomes      tuloksenpoikkeavuus mix
  summaryReference     sex / age bins and reference limits

The summaries are cleaned engine output (post-primary-injection unit, lowercase names), so a little noise is added
back (--noise-rate): upper-case test names and units, old unit spellings from unit_mapping.txt.

Privacy traps: a few tests with only 2-4 people (listed in <out>/privacy_traps.tsv). Nothing downstream may ever
publish them.

Outputs (in --out, default /mnt/disks/data/kanta/synthetic):
  raw/main.txt.gz, raw/freetext.txt.gz, raw/pheno.txt.gz, raw/source_list.tsv   intake inputs
  manifest.tsv                       per pair: rows, people and the parameters used
  privacy_traps.tsv                  the planted small groups
  synthetic.parquet                  engine input (with --run-intake: python -m kanta.intake)

Examples:
  make_synthetic.py                                  # small set, 10-20 rows per pair, ~400k rows
  make_synthetic.py --sizing scaled --run-intake     # full set, ~3.4M rows
  make_synthetic.py --tests b-hb p-krea b-hkr --out /mnt/disks/data/claude/synth_small --run-intake
  make_synthetic.py --max-pairs 500 --run-intake --force
"""
import argparse
import math
import shutil
import subprocess
import sys
import time
import zlib
from pathlib import Path

import numpy as np
import pandas as pd
from kanta import config

REPO = config.REPO_DIR
SUMMARIES = config.PUBLISHED_SUMMARIES_DIR
DATA = config.DATA_DIR
HARM_TABLE_CANDIDATES = [DATA / 'harmonisationTable.tsv',
                         Path.home() / 'Projects/kanta_lab_harmonisation_public/DATA/4_BuildHarmonisationTable/harmonisationTable.tsv']
DEFAULT_OUT = {'log': config.DATA_ROOT / 'synthetic', 'scaled': config.DATA_ROOT / 'synthetic_full'}

BINS = ['Adult-Female', 'Adult-Male', 'Minor-Female', 'Minor-Male']
DEFAULT_BIN_W = np.array([0.48, 0.42, 0.05, 0.05])
MAIN_COLS = ['FINNGENID', 'EVENT_AGE', 'APPROX_EVENT_DAY', 'TIME', 'asiakirjaoid', 'merkintaoid', 'entryoid', 'load_id',
             'file_name', 'laboratoriotutkimusoid', 'laboratoriotutkimusnimike', 'paikallinentutkimusnimike_koodi',
             'paikallinentutkimusnimike_selite', 'tutkimuskoodistonjarjestelma', 'tiedonlahde', 'tutkimusvastauksentila',
             'tutkimustulosarvo', 'tutkimustulosyksikko', 'tutkimuksennaytelaatu', 'tutkimuksentekotapa',
             'tuloksenpoikkeavuus', 'viitearvoryhma', 'viitevalialkuarvo', 'viitevalialkuyksikko', 'viitevaliloppuarvo',
             'viitevaliloppuyksikko', 'palvelutuottaja_organisaatio']
SHARED_COLS = MAIN_COLS[:9]
FREETEXT_COLS = SHARED_COLS + ['tutkimustulosteksti', 'viitevaliteksti']
POS_TEXTS = ['Posit', 'POS', 'positiivinen', '+']
NEG_TEXTS = ['NEGAT', 'negat', 'neg', 'NEG', 'Negatiivinen']
TRAPS = [('zz-trap-two', '', 2), ('zz-trap-three', 'g/l', 3), ('zz-trap-four', 'mmol/l', 4), ('b-hb', 'trapunit', 3)]


def log(msg):
    print(f'[{time.strftime("%H:%M:%S")}] {msg}', flush=True)


# the 30 most frequent local coding systems with an organisation (in that order), as the engine's former
# coding_system_map.tsv listed them; frozen here so the synthetic set doesn't depend on a learned table
LAB_CODING_SYSTEMS = [
    '1.2.246.10.23925196.6.3.2016',
    '1.2.246.10.15675350.6.3.2006',
    '1.2.246.537.10.3575029.12.2.10.1102012566.6.17',
    '1.2.246.537.10.3575029.12.2.10.1101714953.6.17',
    '1.2.246.537.10.3575029.12.2.10.1102048198.6.17',
    '1.2.246.537.10.3575029.12.2.10.1102096026.6.17',
    '1.2.246.537.10.15675350.6.3.2019',
    '1.2.246.10.32210651.6.3.2025',
    '1.2.246.537.10.15675350.6.3.2020',
    '1.2.246.10.15675350.6.3.2017',
    '1.2.246.10.32210651.6.3.2024',
    '1.2.246.537.10.15675350.6.3.2018',
    '1.2.246.10.19275565.6.3.2009',
    '1.2.246.10.32210651.6.3.2023',
    '1.2.246.10.32213166.6.3.2023',
    '1.2.246.10.3493883.10.0.6.3.2025',
    '1.2.246.10.32213166.6.3.2025',
    '1.2.246.10.32213166.6.3.2024',
    '1.2.246.10.32210651.6.3.2026',
    '1.2.246.10.32213086.6.3.2025',
    '1.2.246.10.10938633.6.3.2009',
    '1.2.246.10.32213182.10.0.6.3.2025',
    '1.2.246.10.32213182.10.0.6.3.2024',
    '1.2.246.10.32213086.6.3.2024',
    '1.2.246.10.7259015.10.0.6.3.2022',
    '1.2.246.10.7259015.10.0.6.3.2023',
    '1.2.246.10.32213086.6.3.2023',
    '1.2.246.10.3493883.10.0.6.3.2026',
    '1.2.246.10.7259015.10.0.6.3.2021',
    '1.2.246.10.2116752.6.3.2022',
]


def read_tsv(path):
    return pd.read_csv(path, sep='\t', dtype=str, keep_default_na=False)


def parse_args():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], epilog=__doc__.split('\n', 1)[1],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--out', type=Path, default=None,
                    help=f"Output folder (default: {DEFAULT_OUT['log']} for --sizing log, {DEFAULT_OUT['scaled']} "
                         "for --sizing scaled)")
    ap.add_argument('--summaries-dir', type=Path, default=SUMMARIES, help='Folder with the summary*.tsv aggregates')
    ap.add_argument('--harmonisation-table', type=Path, default=None,
                    help='harmonisationTable.tsv whose keys are added (default: engine data snapshot, else the local '
                         'kanta_lab_harmonisation_public clone; "none" to skip)')
    ap.add_argument('--sizing', choices=['scaled', 'log'], default='log',
                    help='scaled: rows from the real record count (--knee, --scale-low, --scale-high); log: '
                         '--rows-min..--rows-max per pair on a log scale (the small set) (default: log)')
    ap.add_argument('--knee', type=float, default=10000,
                    help='scaled: real records up to this many count at --scale-low, the rest at --scale-high (default: 10000)')
    ap.add_argument('--scale-low', type=float, default=0.1, help='scaled: rows per real record below --knee (default: 0.1)')
    ap.add_argument('--scale-high', type=float, default=1 / 300,
                    help='scaled: rows per real record above --knee (default: 1/300)')
    ap.add_argument('--rows-min', type=int, default=10, help='Rows for the rarest pair, and for pairs not in the summaries (default: 10)')
    ap.add_argument('--rows-max', type=int, default=20, help='log: rows for the most common pair (default: 20)')
    ap.add_argument('--max-pairs', type=int, default=None, help='Keep only the N most common pairs (small runs)')
    ap.add_argument('--tests', nargs='+', default=None, help='Test names to keep, space-separated (small runs)')
    ap.add_argument('--people', type=int, default=100000, help='Size of the synthetic person pool (default: 100000)')
    ap.add_argument('--activity-sigma', type=float, default=1.0,
                    help='Spread (log-normal sigma) of the per-person activity weight: 0 = everyone equally likely '
                         'in every test (default: 1.0)')
    ap.add_argument('--noise-rate', type=float, default=0.05, help='Share of rows with raw-looking noise (default: 0.05)')
    ap.add_argument('--seed', type=int, default=1, help='Random seed (default: 1)')
    ap.add_argument('--run-intake', action='store_true', help='Also run python -m kanta.intake -> <out>/synthetic.parquet')
    ap.add_argument('--force', action='store_true', help='Replace the outputs of a previous run in --out')
    ap.add_argument('--test', action='store_true', help='Quick check: a few tests (b-hb p-krea b-hkr ...) into '
                                                        '/mnt/disks/data/claude/synthetic_test, with intake')
    args = ap.parse_args()
    if args.test:
        args.tests = args.tests or ['b-hb', 'p-krea', 'b-hkr', 'u-keto-o', '-cdt', 'b-hba1c,tk', 'b-inr', 'p-crp']
        if args.out is None:
            args.out = Path('/mnt/disks/data/claude/synthetic_test')
        args.run_intake = True
    if args.out is None:
        args.out = DEFAULT_OUT[args.sizing]
    return args


# ---------------------------------------------------------------- inputs

def load_inputs(args):
    s = {name: read_tsv(args.summaries_dir / f'summary{name}.tsv')
         for name in ('Test', 'UnitSource', 'ValuesSource', 'Values', 'Outcomes', 'Reference')}
    for name, df in s.items():
        log(f'summary{name}: {len(df):,} rows')
    harm = None
    path = args.harmonisation_table
    if path is None:
        path = next((p for p in HARM_TABLE_CANDIDATES if p.is_file()), None)
    if path is not None and str(path) != 'none':
        harm = read_tsv(path)[['TEST_NAME', 'MEASUREMENT_UNIT']]
        log(f'harmonisation table {path}: {len(harm):,} keys')
    else:
        log('no harmonisation table: only summaryTest pairs')
    unit_map = read_tsv(DATA / 'unit_mapping.txt')
    return s, harm, unit_map


def build_pairs(s, harm, args):
    t = s['Test'].copy()
    t = t[~t['TEST_NAME'].isin(['', 'NA'])]
    t['n_records'] = t['n_records'].astype(float)
    t['n_subjects'] = t['n_subjects'].astype(float)
    t['origin'] = 'summary'
    if harm is not None:
        known = set(zip(t['TEST_NAME'], t['MEASUREMENT_UNIT']))
        extra = harm[[(a, b) not in known for a, b in zip(harm['TEST_NAME'], harm['MEASUREMENT_UNIT'])]].copy()
        extra = extra[~extra['TEST_NAME'].isin(['', 'NA'])].drop_duplicates()
        extra['n_records'] = np.nan
        extra['n_subjects'] = np.nan
        extra['origin'] = 'harmonisation_only'
        t = pd.concat([t, extra], ignore_index=True)
        log(f'pairs: {len(t) - len(extra):,} from summaryTest + {len(extra):,} only in the harmonisation table')
    if args.tests:
        t = t[t['TEST_NAME'].isin(set(args.tests))]
    if args.max_pairs:
        t = t.sort_values('n_records', ascending=False, na_position='last').head(args.max_pairs)
    return t.reset_index(drop=True)


def index_by_pair(df, cols):
    return {k: g for k, g in df.groupby(['TEST_NAME', 'MEASUREMENT_UNIT'], sort=False)[cols]}


# ---------------------------------------------------------------- per-pair parameters

def decimals_of(values):
    d = 0
    for v in values:
        if '.' in v:
            d = max(d, len(v.split('.')[1].rstrip('0')))
    return min(d, 3)


class Sampler:
    """Value samplers per pair: deciles of the pair, else the same test's best-covered unit, else the reference
    range, else a generic log-normal."""

    def __init__(self, s):
        v = s['Values']
        self.deciles = {}
        for k, g in v.groupby(['TEST_NAME', 'MEASUREMENT_UNIT'], sort=False):
            g = g.sort_values('decile')
            self.deciles[k] = (g['decile_MEASUREMENT_VALUE'].astype(float).to_numpy(),
                               decimals_of(g['decile_MEASUREMENT_VALUE']), float(g['n_records'].iloc[0]))
        self.by_test = {}
        for (test, unit), (d, dec, n) in self.deciles.items():
            if test not in self.by_test or n > self.by_test[test][2]:
                self.by_test[test] = (d, dec, n)

    def for_pair(self, test, unit, ref):
        if (test, unit) in self.deciles:
            d, dec, _ = self.deciles[(test, unit)]
            return 'deciles', d, dec
        if test in self.by_test:
            d, dec, _ = self.by_test[test]
            return 'test_deciles', d, dec
        if ref is not None:
            lo, hi = ref
            if np.isfinite(lo) and np.isfinite(hi) and hi > lo:
                mid, sd = (lo + hi) / 2, (hi - lo) / 4
                d = mid + sd * np.array([-1.28, -0.84, -0.52, -0.25, 0, 0.25, 0.52, 0.84, 1.28])
                return 'refrange', d, 2
        d = 10 * np.exp(np.array([-1.28, -0.84, -0.52, -0.25, 0, 0.25, 0.52, 0.84, 1.28]))
        return 'generic', d, 1


def draw_values(rng, d, dec, n):
    """Inverse CDF: linear between the deciles at 0.1..0.9, tails extended linearly to 0 and 1, clamped at 0
    when the distribution is non-negative."""
    q = np.linspace(0.1, 0.9, 9)
    lo = d[0] - (d[1] - d[0])
    hi = d[-1] + (d[-1] - d[-2])
    xs = np.concatenate([[0.0], q, [1.0]])
    ys = np.concatenate([[lo], d, [hi]])
    u = rng.random(n)
    vals = np.interp(u, xs, ys)
    if d[0] >= 0:
        vals = np.maximum(vals, 0)
    return np.round(vals, dec)


def fmt(x, dec):
    return f'{x:.{dec}f}'


# ---------------------------------------------------------------- main build

def alloc(rng, n, p):
    """n category indices in proportions p (largest remainder, ties broken at random), shuffled: exact counts, so a
    category's share is the real one and a category with an expected count well under one row does not appear."""
    p = np.asarray(p, dtype=float)
    if n <= 0 or p.sum() <= 0:
        return np.zeros(max(n, 0), dtype=int)
    exp = n * p / p.sum()
    cnt = np.floor(exp).astype(int)
    rem = n - cnt.sum()
    if rem:
        frac = exp - cnt
        idx = rng.choice(len(p), size=rem, replace=False, p=frac / frac.sum()) if frac.sum() > 0 else \
            rng.choice(len(p), size=rem, replace=False)
        cnt[idx] += 1
    out = np.repeat(np.arange(len(p)), cnt)
    rng.shuffle(out)
    return out


def exact_mask(rng, n, share):
    """Boolean mask of n rows with round(n * share) True, at random positions."""
    k = int(round(n * min(max(share, 0.0), 1.0)))
    m = np.zeros(n, dtype=bool)
    if k:
        m[rng.choice(n, size=k, replace=False)] = True
    return m


def pair_rows(args, n_records):
    """Rows for a pair with n_records real records (NaN: not in the summaries)."""
    if not np.isfinite(n_records):
        return args.rows_min
    scaled = min(n_records, args.knee) * args.scale_low + max(0.0, n_records - args.knee) * args.scale_high
    return max(args.rows_min, int(round(scaled)))


class PersonPool:
    """One pool per sex; each person has a log-normal activity weight, so busy people recur across tests."""

    def __init__(self, rng, ids, sigma):
        self.rng, self.ids = rng, ids
        w = rng.lognormal(0.0, sigma, len(ids)) if sigma > 0 else np.ones(len(ids))
        self.cum = np.cumsum(w) / w.sum()

    def draw(self, k):
        """k distinct people, weighted by activity."""
        if k <= 0:
            return self.ids[:0]
        got = np.empty(0, dtype=self.ids.dtype)
        while len(got) < k:
            idx = np.searchsorted(self.cum, self.rng.random(2 * (k - len(got)) + 8))
            got = pd.unique(np.concatenate([got, self.ids[np.minimum(idx, len(self.ids) - 1)]]))
        return np.asarray(got[:k])


def build(args):
    rng = np.random.default_rng(args.seed)
    s, harm, unit_map = load_inputs(args)
    pairs = build_pairs(s, harm, args)
    if pairs.empty:
        sys.exit('No pairs selected: check --tests / --max-pairs')
    log(f'selected pairs: {len(pairs):,} ({pairs["TEST_NAME"].nunique():,} tests), sizing: {args.sizing}')

    key = ['TEST_NAME', 'MEASUREMENT_UNIT']
    n_rec = {tuple(k): float(v) for *k, v in s['Test'][key + ['n_records']].itertuples(index=False)}
    def share_table(df, col, cats):
        out = {}
        for k, g in df.groupby(key, sort=False):
            tot = n_rec.get(k)
            if not tot:
                continue
            nn = dict(zip(g[col], g['n_records'].astype(float)))
            out[k] = {c: nn.get(c, 0.0) / tot for c in cats}
        return out
    unit_src = share_table(s['UnitSource'], 'unit_source', ['PrimaryInjection'])
    value_src = share_table(s['ValuesSource'], 'value_source', ['Source', 'Extracted', 'QCOut'])
    outcomes = {}
    for k, g in s['Outcomes'].groupby(key, sort=False):
        outcomes[k] = (g['TEST_OUTCOME'].to_numpy(), g['n_TEST_OUTCOME'].astype(float).to_numpy())
    refs = {}
    # summaryReference: per-side medians and counts (REFERENCE_RANGE_<SIDE>_MEDIAN, n_records_<side>), or the older
    # means with one n_records per bin
    stat = 'MEDIAN' if 'REFERENCE_RANGE_LOW_MEDIAN' in s['Reference'].columns else 'MEAN'
    for k, g in s['Reference'].groupby(key, sort=False):
        if 'n_records' in g:
            recs = g['n_records'].astype(float)
        else:
            recs = g[['n_records_low', 'n_records_high']].apply(pd.to_numeric, errors='coerce').max(axis=1).fillna(0.0)
        w = dict(zip(g['DEMOGRAPHICS_BIN'], recs))
        lim = {b: (float(lo or 'nan'), float(hi or 'nan'))
               for b, lo, hi in zip(g['DEMOGRAPHICS_BIN'], g[f'REFERENCE_RANGE_LOW_{stat}'], g[f'REFERENCE_RANGE_HIGH_{stat}'])}
        refs[k] = (np.array([w.get(b, 0.0) for b in BINS]), lim)
    sampler = Sampler(s)
    old_spellings = unit_map.groupby('MEASUREMENT_UNIT')['OLD_UNIT'].apply(list).to_dict()

    # labs: LAB_CODING_SYSTEMS, weighted 1/rank; one fake SP hash each
    labs = LAB_CODING_SYSTEMS
    lab_cs = np.array(labs, dtype=object)
    lab_w = 1.0 / np.arange(1, len(labs) + 1)
    lab_w /= lab_w.sum()
    lab_sp = np.array([f'{rng.integers(16**15):015x}{i:02d}{rng.integers(16**15):015x}' for i in range(len(labs))])

    # person pool, split by sex, with activity weights
    n_f = args.people // 2
    females = np.array([f'FG_SYN{i:07d}' for i in range(n_f)], dtype=object)
    males = np.array([f'FG_SYN{i:07d}' for i in range(n_f, args.people)], dtype=object)
    pools = (PersonPool(rng, females, args.activity_sigma), PersonPool(rng, males, args.activity_sigma))
    used_f, used_m = set(), set()

    lognr = np.log10(pairs['n_records'].dropna().clip(lower=1))
    lmin, lmax = (lognr.min(), lognr.max()) if len(lognr) else (0, 1)

    parts = []          # one dict of column arrays per pair
    manifest = []
    dist_counts = {}

    def add_pair(test, unit, n_rows, n_people, params, force_people=None):
        k = (test, unit)
        ref = refs.get(k)
        bin_w = ref[0] if ref is not None and ref[0].sum() > 0 else DEFAULT_BIN_W * 1.0
        # people and their sex-age bins (0 Adult-F, 1 Adult-M, 2 Minor-F, 3 Minor-M), counts in the real proportions
        p_bins = alloc(rng, n_people, bin_w)
        if force_people is not None:
            people = np.asarray(force_people, dtype=object)
            p_bins = np.array([0 if p in used_f_trap else 1 for p in people])
        else:
            is_f = p_bins % 2 == 0
            people = np.empty(n_people, dtype=object)
            people[is_f] = pools[0].draw(int(is_f.sum()))
            people[~is_f] = pools[1].draw(int((~is_f).sum()))
            used_f.update(people[is_f]); used_m.update(people[~is_f])
        row_person = np.concatenate([np.arange(n_people), rng.integers(0, n_people, n_rows - n_people)])
        rng.shuffle(row_person)
        r_bins = p_bins[row_person]
        r_ids = people[row_person]
        ages = np.where(r_bins >= 2, rng.uniform(1, 17.99, n_rows), rng.uniform(18, 92, n_rows))

        # value presence / extraction / injection: exact counts
        vs = value_src.get(k)
        p_val = min(1.0, sum(vs.values())) if vs else 0.5
        p_ext = vs['Extracted'] if vs else 0.0
        has_val = exact_mask(rng, n_rows, p_val)
        n_val = int(has_val.sum())
        val_idx = np.flatnonzero(has_val)
        is_ext = np.zeros(n_rows, dtype=bool)
        is_ext[val_idx[exact_mask(rng, n_val, p_ext / p_val if p_val > 0 else 0)]] = True
        p_inj = unit_src.get(k, {}).get('PrimaryInjection', 0.0) if unit else 0.0
        is_inj = np.zeros(n_rows, dtype=bool)
        is_inj[val_idx[exact_mask(rng, n_val, p_inj / p_val if p_val > 0 else 0)]] = True

        ref_lim = None
        if ref is not None:
            lims = [ref[1].get(b) for b in BINS if b in ref[1]]
            lims = [x for x in lims if x is not None and np.isfinite(x[0]) and np.isfinite(x[1])]
            if lims:
                ref_lim = (np.mean([x[0] for x in lims]), np.mean([x[1] for x in lims]))
        dist, d, dec = sampler.for_pair(test, unit, ref_lim)
        dist_counts[dist] = dist_counts.get(dist, 0) + 1
        vals = draw_values(rng, d, dec, n_rows)

        # reference ranges: share of rows that have them = the pair's reference rows / its rows
        p_ref = min(1.0, ref[0].sum() / n_rec[k]) if ref is not None and n_rec.get(k) else 0.0
        has_ref = exact_mask(rng, n_rows, p_ref)
        ref_as_text = np.zeros(n_rows, dtype=bool)
        ref_idx = np.flatnonzero(has_ref)
        ref_as_text[ref_idx[exact_mask(rng, len(ref_idx), 0.1)]] = True

        # outcomes: exact counts in the real proportions, the rest without an outcome
        oc = outcomes.get(k)
        if oc is not None and n_rec.get(k):
            cats, nn = oc
            p_none = max(0.0, 1 - nn.sum() / n_rec[k])
            labels = np.concatenate([cats, ['NA']]).astype(object)
            outcome = labels[alloc(rng, n_rows, np.concatenate([nn / n_rec[k], [p_none]]))]
        else:
            outcome = np.full(n_rows, 'NA', dtype=object)

        # reference limits per row's bin. The outcome keeps its real mix (rows without one stay without); where a row
        # has a value, a range and an H / L / N outcome, the value is moved to agree with it: above the range for H,
        # below for L, inside for N
        lo_b = np.array([ref[1].get(b, (np.nan, np.nan))[0] if ref is not None else np.nan for b in BINS])
        hi_b = np.array([ref[1].get(b, (np.nan, np.nan))[1] if ref is not None else np.nan for b in BINS])
        lo, hi = lo_b[r_bins], hi_b[r_bins]
        lim_ok = has_ref & np.isfinite(lo) & np.isfinite(hi) & (hi > lo)
        width = np.where(lim_ok, hi - lo, 0.0)
        u = rng.random(n_rows)
        fix_h = lim_ok & has_val & (outcome == 'H') & (vals <= hi)
        fix_l = lim_ok & has_val & (outcome == 'L') & (vals >= lo) & (lo > 0)
        fix_n = lim_ok & has_val & (outcome == 'N') & ((vals < lo) | (vals > hi))
        vals = vals.copy()
        vals[fix_h] = hi[fix_h] + width[fix_h] * (0.02 + 0.5 * u[fix_h])
        vals[fix_l] = lo[fix_l] * (0.98 - 0.4 * u[fix_l])
        vals[fix_n] = lo[fix_n] + width[fix_n] * (0.05 + 0.9 * u[fix_n])
        vals = np.round(vals, dec)
        v_s = np.char.mod(f'%.{dec}f', vals).astype(object)
        rdec = max(dec, 1)
        lo_s = np.char.mod(f'%.{rdec}f', np.nan_to_num(lo)).astype(object)
        hi_s = np.char.mod(f'%.{rdec}f', np.nan_to_num(hi)).astype(object)
        ref_text = np.where(lim_ok & ref_as_text, lo_s + '-' + hi_s, 'NA').astype(object)
        lo_txt = np.where(lim_ok & ~ref_as_text, lo_s, 'NA').astype(object)
        hi_txt = np.where(lim_ok & ~ref_as_text, hi_s, 'NA').astype(object)

        # names and units, with raw-looking noise
        noise = rng.random(n_rows) < args.noise_rate
        t_name = np.where(noise & (rng.random(n_rows) < 0.5), test.upper(), test).astype(object)
        u_raw = np.full(n_rows, unit if unit else 'NA', dtype=object)
        if unit:
            alts = old_spellings.get(unit)
            u_raw[noise] = unit.upper()
            if alts:
                use_alt = noise & (rng.random(n_rows) < 0.5)
                u_raw[use_alt] = rng.choice(alts, int(use_alt.sum()))
        u_raw[is_inj] = np.where(rng.random(int(is_inj.sum())) < 0.8, 'NA', '')

        # values: in the value column, or only in the free text (extracted)
        val_txt = np.where(has_val & ~is_ext, v_s, 'NA').astype(object)
        free = np.full(n_rows, 'NA', dtype=object)
        r = rng.random(n_rows)
        ext_plain = is_ext & (r < 0.5)
        ext_unit = is_ext & (r >= 0.5) & (r < 0.8) & bool(unit)
        ext_tulos = is_ext & ~ext_plain & ~ext_unit
        free[ext_plain] = v_s[ext_plain]
        if unit:
            free[ext_unit] = v_s[ext_unit] + f' {unit}'
        free[ext_tulos] = 'tulos: ' + v_s[ext_tulos]

        # no value: pos/neg texts, or now and then a "<limit" text
        noval = ~has_val
        pos, neg = noval & (outcome == 'POS'), noval & (outcome == 'NEG')
        free[pos] = rng.choice(POS_TEXTS, int(pos.sum()))
        free[neg] = rng.choice(NEG_TEXTS, int(neg.sum()))
        lt = noval & ~pos & ~neg & (rng.random(n_rows) < 0.1)
        free[lt] = f'<{d[0]:.{dec}f}'

        unit_ref = unit if unit else 'NA'
        parts.append({
            'FINNGENID': r_ids, 'EVENT_AGE': ages, 'day': rng.integers(0, 11 * 365, n_rows),
            'lab': rng.choice(len(lab_cs), size=n_rows, p=lab_w),
            'paikallinentutkimusnimike_koodi': np.full(n_rows, f'L-{zlib.crc32(test.encode()) % 100000:05d}', dtype=object),
            'paikallinentutkimusnimike_selite': t_name, 'tutkimustulosarvo': val_txt, 'tutkimustulosyksikko': u_raw,
            'tuloksenpoikkeavuus': outcome, 'viitevalialkuarvo': lo_txt, 'viitevaliloppuarvo': hi_txt,
            'viitevalialkuyksikko': np.where(lo_txt != 'NA', unit_ref, 'NA').astype(object),
            'viitevaliloppuyksikko': np.where(hi_txt != 'NA', unit_ref, 'NA').astype(object),
            'tutkimustulosteksti': free, 'viitevaliteksti': ref_text})
        manifest.append({'TEST_NAME': test, 'MEASUREMENT_UNIT': unit, 'origin': params.get('origin', ''),
                         'real_records': params.get('real_records', ''), 'rows': n_rows, 'people': n_people,
                         'value_dist': dist, 'p_value': round(p_val, 3), 'p_extracted': round(p_ext, 3),
                         'p_injected': round(p_inj, 3), 'p_ref': round(p_ref, 3)})

    used_f_trap = set()
    t0 = time.time()
    n_done = 0
    for i, row in enumerate(pairs.itertuples(index=False)):
        n = row.n_records
        if args.sizing == 'scaled':
            n_rows = pair_rows(args, n)
        elif np.isfinite(n) and lmax > lmin:
            n_rows = args.rows_min + round((args.rows_max - args.rows_min) * (math.log10(max(n, 1)) - lmin) / (lmax - lmin))
        else:
            n_rows = args.rows_min
        ratio = row.n_subjects / n if np.isfinite(n) and n > 0 else 0.8
        n_people = int(min(n_rows, max(6, round(n_rows * ratio))))
        add_pair(row.TEST_NAME, row.MEASUREMENT_UNIT, n_rows, n_people,
                 {'origin': row.origin, 'real_records': '' if not np.isfinite(n) else int(n)})
        n_done += n_rows
        if (i + 1) % 5000 == 0:
            log(f'  {i + 1:,}/{len(pairs):,} pairs, {n_done:,} rows ({time.time() - t0:.0f}s)')

    traps = []
    for test, unit, k in TRAPS:
        people = np.array([f'FG_TRAP_{test}_{unit}_{j}' for j in range(k)], dtype=object)
        used_f_trap.update(people[::2])
        add_pair(test, unit, 10, k, {'origin': 'privacy_trap'}, force_people=people)
        traps.append({'TEST_NAME': test, 'MEASUREMENT_UNIT': unit, 'people': k, 'rows': 10})
    log(f'value distributions used (pairs): {dist_counts}')

    # one frame; per-row ids, times and constants filled here in one go
    df = pd.DataFrame({c: np.concatenate([p[c] for p in parts]) for c in parts[0]})
    del parts
    n = len(df)
    hexes = lambda: pd.Series(rng.integers(0, 2**62, n, dtype=np.int64)).map('{:016x}'.format)
    df['EVENT_AGE'] = np.char.mod('%.2f', df['EVENT_AGE'].to_numpy())
    df['APPROX_EVENT_DAY'] = (pd.Timestamp('2014-01-01') + pd.to_timedelta(df.pop('day'), unit='D')).dt.strftime('%Y-%m-%d')
    df['TIME'] = (pd.Series(rng.integers(0, 24, n)).astype(str).str.zfill(2) + ':'
                  + pd.Series(rng.integers(0, 60, n)).astype(str).str.zfill(2))
    for c in ('asiakirjaoid', 'merkintaoid', 'entryoid'):
        df[c] = hexes() + hexes()
    lab = df.pop('lab').to_numpy()
    df['load_id'] = 'LOADID_SYNTHETIC'
    df['file_name'] = pd.Series(lab).map('synthetic_{:02d}'.format)
    df['laboratoriotutkimusoid'] = '1.2.246.10.0.10.' + pd.Series(rng.integers(0, 10**9, n)).astype(str)
    df['laboratoriotutkimusnimike'] = 'NA'
    df['tutkimuskoodistonjarjestelma'] = lab_cs[lab]
    df['tiedonlahde'] = 'LABORATORIO'
    df['tutkimusvastauksentila'] = np.where(rng.random(n) < 0.01, 'X', 'F')
    df['tutkimuksennaytelaatu'] = 'NA'
    df['tutkimuksentekotapa'] = '1'
    df['viitearvoryhma'] = 'NA'
    df['palvelutuottaja_organisaatio'] = lab_sp[lab]
    used = {p: 'female' for p in used_f} | {p: 'male' for p in used_m}
    for p in df.loc[df['FINNGENID'].str.startswith('FG_TRAP_'), 'FINNGENID'].unique():
        used[p] = 'female' if p in used_f_trap else 'male'
    log(f'built {n:,} rows, {len(used):,} people')
    return df, pd.DataFrame(manifest), pd.DataFrame(traps), used


def write_outputs(args, df, manifest, traps, used):
    out = args.out
    raw = out / 'raw'
    targets = [raw, out / 'manifest.tsv', out / 'privacy_traps.tsv', out / 'synthetic.parquet',
               out / 'synthetic_duplicates.parquet', out / 'synthetic_assembled.parquet']
    existing = [p for p in targets if p.exists()]
    if existing and not args.force:
        sys.exit(f'Outputs already exist in {out} (use --force to replace): {[p.name for p in existing]}')
    for p in existing:
        shutil.rmtree(p) if p.is_dir() else p.unlink()
    raw.mkdir(parents=True, exist_ok=True)

    order = np.random.default_rng(args.seed + 1).permutation(len(df))
    df = df.iloc[order].reset_index(drop=True)
    df[MAIN_COLS].to_csv(raw / 'main.txt.gz', sep='\t', index=False, compression='gzip')
    df[FREETEXT_COLS].to_csv(raw / 'freetext.txt.gz', sep='\t', index=False, compression='gzip')
    pheno = pd.DataFrame({'FINNGENID': list(used), 'SEX': list(used.values())}).sort_values('FINNGENID')
    pheno.to_csv(raw / 'pheno.txt.gz', sep='\t', index=False, compression='gzip')
    (raw / 'source_list.tsv').write_text(f'{raw / "main.txt.gz"}\t{raw / "freetext.txt.gz"}\n')
    manifest.to_csv(out / 'manifest.tsv', sep='\t', index=False)
    traps.to_csv(out / 'privacy_traps.tsv', sep='\t', index=False)
    log(f'wrote {raw}: {len(df):,} rows, {len(pheno):,} people, {df["paikallinentutkimusnimike_selite"].str.lower().nunique():,} '
        f'test names; manifest {len(manifest):,} pairs; {len(traps)} privacy traps')
    log(f'  value present {np.mean(df["tutkimustulosarvo"] != "NA"):.1%}, free-text only '
        f'{np.mean((df["tutkimustulosarvo"] == "NA") & (df["tutkimustulosteksti"] != "NA")):.1%}, no unit '
        f'{np.mean(df["tutkimustulosyksikko"].isin(["NA", ""])):.1%}, outcome set {np.mean(df["tuloksenpoikkeavuus"] != "NA"):.1%}')


def run_intake(args):
    raw = args.out / 'raw'
    cmd = [sys.executable, '-m', 'kanta.intake', '--source-list-file', str(raw / 'source_list.tsv'),
           '--phenotype-file', str(raw / 'pheno.txt.gz'), '--output-dir', str(args.out), '--prefix', 'synthetic',
           '--partition-n-buckets', '4']
    log('running intake: ' + ' '.join(cmd))
    subprocess.run(cmd, check=True, cwd=REPO)
    log(f'engine input: {args.out / "synthetic.parquet"}')


def main():
    args = parse_args()
    log(f'output folder: {args.out}')
    df, manifest, traps, used = build(args)
    write_outputs(args, df, manifest, traps, used)
    if args.run_intake:
        run_intake(args)
    log('done')


if __name__ == '__main__':
    main()

# regions

Research on the regional assignment of people: never imported by the package, not run by the WDLs.

The Service Provider rule (name and region of each SP) is `kanta.sp`; the pipeline writes it as `kanta_sp_names.tsv`
(`python -m kanta.report.sp_names`). Scripts default `--input` to the latest engine run (`kanta.runs`).

**`region_people.py`**: assigns each person their most likely maakunta from their SPs. It then validates the assignment against region of birth, cohort, the vitamin D seasonal cycle and THL disease references.
```
python3 scripts/analysis/regions/region_people.py [--input <engine_output>.parquet] [--sp-names kanta_sp_names.tsv] [--threshold 50] [--pheno PATH]
```
Each SP's maakunta comes from `kanta_sp_names.tsv` of the same engine run (`python -m kanta.report.sp_names`, the pipeline's `sp_names` step; default: next to `--input`), so the regions are the ones the QC reports show. An SP whose regional rows are under 5% of its rows with an organisation has none there: in the full run, nationwide private chains (Terveystalo, Mehiläinen, …) with a few stray municipal rows. `--sp-min-pct` also drops SPs whose maakunta is too mixed.

Main output: `person_maakunta_t50.tsv` (row-level, stays on the data side). The aggregates are `vitd_*_t50.tsv`, `disease_vs_thl_*.tsv` and the figures; person counts under `--min-cell` are `BELOW_THRESHOLD`. The settings are in every output's name, so a run with other settings doesn't reuse the cached files:
```
disease_vs_thl:  maakunta         ...  n_people  n_cases  finngen_index  thl_index
                 Pohjois-Karjala  ...  21000     2400     112            115
```

## data

`data/sotkanet_health_index_<year>.tsv`, `data/thl_ttr_incidence_<first>_<last>.tsv`: THL's regional disease references
for `region_people.py`.

- **`fetch_thl_reference.py`**: downloads the THL reference tables next to itself (Sotkanet health index, infectious disease register incidence), so `region_people.py` runs offline.
  ```
  python3 scripts/analysis/regions/data/fetch_thl_reference.py [--year 2024]
  ```

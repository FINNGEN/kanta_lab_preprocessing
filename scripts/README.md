# scripts

Only what isn't part of the pipeline. Everything the WDLs run, and everything reused, is in the `kanta` package
(`src/kanta/`, `python -m kanta.<...>`). Nothing in the package imports from here.

- `dev/`: development tooling. `dev/synthetic/` builds the synthetic data set from `published/summaries/` and compares
  engine runs on it (see its README).
- `analysis/`: research and one-off scripts, never imported and never run by the WDLs: `hospital/`, `regions/`
  (people's maakunta from their Service Providers), `thl/`.

Scripts here import `kanta` (the package) for paths (`kanta.config`), runs (`kanta.runs`) and shared rules, never each
other.

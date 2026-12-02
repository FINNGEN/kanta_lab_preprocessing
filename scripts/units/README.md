# units

Review of the engine's global unit rules: [`unit_mapping.txt`](/src/kanta/engine/data/unit_mapping.txt) (exact
spellings) and `UNIT_REPLACEMENTS` in [`config.py`](/src/kanta/config.py) (regexes, applied only to what the mapping
didn't match). Test-specific unit decisions are not here: they are secondary injection, in the harmonisation table.

## Main

**`unit_mapping_review.py`**: `unit_mapping.txt` rule by rule, with what each rule changed in an engine run. The
WDL's `unit_review` task runs it after each engine run; `release` publishes it as
`<release>_unit_mapping_review.tsv`, next to `<release>_unit_lookup.tsv`.

```
python3 unit_mapping_review.py [--input <engine_output>.parquet] [--unit-mapping FILE] [--out FILE]
                               [--top 5] [--min-people 5] [--drop-below-threshold] [--test]
```

`--input` defaults to the most recent engine run in `/mnt/disks/data/kanta/engine`; `--unit-mapping` to the
installed kanta's `unit_mapping.txt` (pass the run's if it differs); the output to `<prefix>_unit_mapping_review.tsv`
in the run folder. It needs only the main output: each distinct unit as sent (`source::MEASUREMENT_UNIT`) goes through
the engine's own unit cleaning (`fix_unit.describe_units`), which depends on the spelling alone.

Every row of `unit_mapping.txt`, in order, with its four columns (`OLD_UNIT`, `MEASUREMENT_UNIT`, `SOURCE`, `NOTES`),
plus:

| Column | |
|---|---|
| `n_records`, `n_people` | rows the rule changed in the run, and the people behind them (`0`: the rule never fired) |
| `share_harmonised` | % of those rows that end up with an OMOP ID (not `NA` / `0`) |
| `n_tests`, `tests` | test names of those rows: how many, and the top ones as `name share% (people)` |
| `n_omops`, `omops` | OMOP IDs of those rows (after harmonisation), the same way, with the concept name |

Then the spellings only the regexes changed, one row per stripped → cleaned pair, with `SOURCE` `UNIT_REPLACEMENTS`
(and, if the run used a different mapping file, its changes with `SOURCE` `unit_map, not in this file`).

Example (fictitious numbers):

```
OLD_UNIT  MEASUREMENT_UNIT  SOURCE  n_records  n_people  share_harmonised  n_tests  tests                          n_omops  omops
10e9/l    e9/l              regex   1200       800       97.5              6        b-leuk 60.0% (500); ...        3        3000905 Leukocytes ... 60.0% (500); ...
```

`OLD_UNIT` is the unit after character stripping (`config.UNIT_STRIP_CHARS`, lower case), the key the mapping matches
on: raw spellings that strip alike (`INR`, `INR_______`) are one row. The raw spellings are in the run's
`_unit_lookup.tsv` (one row per raw spelling of >= 5 people, with what stripping, the mapping and the regexes made of
it).

What to look at:
- `n_records` 0: a dead rule (or a spelling this run doesn't have);
- low `share_harmonised`: the rule sends rows to test x unit pairs the harmonisation table doesn't know (a wrong
  rule, or a missing table row);
- many tests with unrelated OMOP IDs: is the rule really true for every test?
- `UNIT_REPLACEMENTS` rows: spellings only a regex catches; a right one can be added to `unit_mapping.txt` as an
  exact row (`SOURCE` `regex`), a wrong one points to a regex to fix.

Privacy: totals of fewer than `--min-people` people are written as `BELOW_THRESHOLD`, and tests / OMOP IDs with fewer
are left out of the lists. `--drop-below-threshold` (used by the WDL) also leaves out the appended spellings under the
threshold, as `_unit_lookup.tsv` does; the mapping rows stay, their spellings being in the repo. Shares are not
secondary-suppressed: the output is for review, not for publishing.

"""The audit's vocabulary, shared by the audit (kanta.qc_portal.audit) and the portal: verdicts and their colours,
unit stages, concept names from the harmonisation table, and the wide outcome tables."""

import numpy as np
import pandas as pd

from kanta import privacy as P
from kanta.qc_portal import common as C

BELOW = P.BELOW


NO_VALUE = "no value > 0"


VERDICTS = [  # (name, color, flagged) -- order = legend / stacking order
    ("ok", "#0ca30c", False),
    ("ok (no range)", "#7fc97f", False),
    ("value extreme", "#c3c2b7", False),
    ("wrong unit", "#d03b3b", True),
    ("value mis-scaled", "#ec835a", True),
    ("range off scale", "#fab219", True),
    ("inconsistent", "#6250d6", True),
    ("value off (no range)", "#e87ba4", True),
    ("unharmonized: fixable", "#2a78d6", True),
    ("unharmonized: conflict", "#184f95", True),
    ("unharmonized: no unit for factor", "#86b6ef", True),
    ("unharmonized: no range", "#8f8e86", True),
    (NO_VALUE, "#e0ded6", False),
]


VCOLOR = {v: c for v, c, _ in VERDICTS}


FLAGGED = [v for v, _, f in VERDICTS if f]


STAGES = [("lab", "#52514e"), ("injected", "#2a78d6"), ("rewritten", "#eb6834"), ("no unit", "#c3c2b7"),
          ("unknown", "#e0ded6")]


_INFO = {}


def _clean(x):
    return x if isinstance(x, str) and x.strip() and x.strip().upper() != "NA" else None


def concept_info(omop_id, table_file=None):
    """(name, quantity, harmonized unit) of a concept from the harmonisation table: its APPROVED rows (the name and
    property of any row when it has none; then no harmonized unit). None where unknown."""
    t = C.harmonisation_table(table_file)
    if table_file not in _INFO:  # per concept of the APPROVED rows: name, property, the most common harmonised unit
        a = t[(t["mapping_status"] == "APPROVED") & (t["concept_id"] != "NA")]
        units = a[a["HARMONISED_UNIT"] != "NA"].groupby("concept_id")["HARMONISED_UNIT"].agg(
            lambda u: u.value_counts().index[0])
        _INFO[table_file] = a.groupby("concept_id")[["concept_name", "has_property"]].first().join(units).fillna("NA")
    info, o = _INFO[table_file], str(omop_id)
    if o in info.index:
        r = info.loc[o]
        return _clean(r["concept_name"]), _clean(r["has_property"]), _clean(r["HARMONISED_UNIT"])
    hit = t[t["concept_id"] == o]
    return (_clean(hit["concept_name"].iloc[0]), _clean(hit["has_property"].iloc[0]), None) if len(hit) else (None,) * 3


def fmt(x):
    if x is None or (isinstance(x, float) and not np.isfinite(x)):
        return ""
    return f"{x:.0f}" if abs(x) >= 1000 else f"{x:.3g}"


def test_locations_wide(tl):
    """test name x location (long, with ok) -> one row per test name: pct_number, pct_text, pct_posneg, pct_nothing
    (0 where it has none, BELOW_THRESHOLD where hidden)."""
    rows = []
    for test, g in tl.groupby("test", sort=False):
        g = g.set_index("cls")
        row = {"test": test}
        for cls in C.LOC_CLASSES:
            row["pct_" + cls.replace("/", "")] = (0.0 if cls not in g.index else round(float(g.at[cls, "pct"]), 2)
                                                  if bool(g.at[cls, "ok"]) else BELOW)
        rows.append(row)
    return pd.DataFrame(rows, columns=["test"] + ["pct_" + c.replace("/", "") for c in C.LOC_CLASSES])


OC_CLASSES = C.OC_CLASSES  # TEST_OUTCOME classes (HH / LL / AA merged in; NA: none)


def outcomes_wide(to, key="test"):
    """`key` x outcome class (long, with ok) -> one row per `key`: pct_H, pct_L, pct_N, pct_A, pct_other, pct_NA (0
    where it has none, BELOW_THRESHOLD where hidden)."""
    rows = []
    for k, g in to.groupby(key, sort=False):
        g = g.set_index("cls")
        rows.append({key: k} | {f"pct_{c}": (0.0 if c not in g.index else round(float(g.at[c, "pct"]), 2)
                                            if bool(g.at[c, "ok"]) else BELOW) for c in OC_CLASSES})
    return pd.DataFrame(rows, columns=[key] + [f"pct_{c}" for c in OC_CLASSES])

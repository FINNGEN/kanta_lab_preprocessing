"""Static reference/mapping tables loaded from disk, used by the engine's filters.

Each loader is @lru_cache'd per process, plus a per-run pickle cache (set_cache_dir())
so worker processes can deserialize tables warm_all() already built, instead of
re-parsing them. A loader logs what it read inside its compute(), so once per run.
"""

import csv
import logging
import pickle
import re
from functools import lru_cache
from pathlib import Path

import numpy as np
import pandas as pd

from kanta import config

logger = logging.getLogger(__name__)

# Set once via set_cache_dir() (by main(), before dispatching to workers). None means "no
# pickle cache available" — callers still work, just without the cross-process speedup.
_CACHE_DIR: Path | None = None


def set_cache_dir(path: Path) -> None:
    """Point the per-run pickle cache at `path` (created fresh once per run by the caller)."""
    global _CACHE_DIR
    _CACHE_DIR = path


# Set via set_input_file() (by main(), before warm_all()): the engine's input, whose unit column get_unit_lookup()
# counts. None outside an engine run (scripts, unit tests): then there is no lookup and the filters fall back to
# cleaning row by row, and to the convertible units for free text.
_INPUT_FILE: Path | None = None


def set_input_file(path: Path) -> None:
    """Point get_unit_lookup() at the engine's input file."""
    global _INPUT_FILE
    _INPUT_FILE = Path(path)


def _cached(key: str, compute):
    """Pickle-cache compute()'s result under _CACHE_DIR, keyed by `key`.

    Computes without caching if _CACHE_DIR isn't set.
    """
    if _CACHE_DIR is None:
        return compute()

    cache_path = _CACHE_DIR / f"{key}.pkl"
    if cache_path.exists():
        return pickle.loads(cache_path.read_bytes())

    result = compute()
    cache_path.write_bytes(pickle.dumps(result))
    return result


class FallbackToKeyDict(dict):
    """Dict whose lookups (including via Series.map) fall back to the key itself when missing."""

    def __missing__(self, key):
        return key


def read_thl_lab_map(path: Path | str) -> dict[str, str]:
    """A THL codeserver export (";"-delimited, ISO-8859-1) as CodeId -> abbreviation, lowercased with spaces stripped:
    the test name the engine gives a row carrying that national code."""
    df = pd.read_csv(path, sep=";", encoding="latin-1", usecols=["CodeId", "Abbreviation"], dtype=str)
    abbreviation = df["Abbreviation"].fillna("").str.replace(" ", "", regex=False).str.lower()
    return dict(zip(df["CodeId"], abbreviation))


@lru_cache(maxsize=1)
def get_thl_lab_map() -> FallbackToKeyDict:
    """National (THL) lab id -> abbreviation mapping, lowercased with spaces stripped (the committed snapshot, updated
    only by `python -m kanta.refs fetch thl`)."""

    def compute():
        result = FallbackToKeyDict(read_thl_lab_map(config.THL_LAB_ID_ABBREVIATION_FILE))
        logger.info(f"[reference_data] thl_lab_map: {len(result)} codes")
        return result

    return _cached("thl_lab_map", compute)


@lru_cache(maxsize=1)
def get_org_codes() -> dict[str, tuple[str, str]]:
    """Organisation code -> (organisation name, maakunta), from config.ORG_CODES_FILE: every organisation of THL's sote
    register, built by kanta.refs.orgs (pinned in the refs lock; updated only through `python -m kanta.refs fetch
    sote`). "NA" for an unknown maakunta (private organisations, labs serving several regions)."""

    def compute():
        df = pd.read_csv(config.ORG_CODES_FILE, sep="\t", usecols=["code", "org_name", "maakunta"], dtype=str,
                         keep_default_na=False)
        df = df[df["org_name"] != ""]
        logger.info(f"[reference_data] org_codes: {len(df)} organisation codes")
        return dict(zip(df["code"], zip(df["org_name"], df["maakunta"].replace("", "NA"))))

    return _cached("org_codes", compute)


@lru_cache(maxsize=1)
def get_unit_map() -> dict[str, str]:
    """Raw/dirty MEASUREMENT_UNIT string -> corrected unit, from a manually curated table."""

    def compute():
        df = pd.read_csv(
            config.UNIT_MAP_FILE,
            sep="\t",
            usecols=["OLD_UNIT", "MEASUREMENT_UNIT"],
            dtype=str,
            keep_default_na=False,  # "NA" is a target (a token that is not a unit -> no unit), kept as the string
        )
        logger.info(f"[reference_data] unit_map: {len(df)} spellings")
        return dict(zip(df["OLD_UNIT"], df["MEASUREMENT_UNIT"]))

    return _cached("unit_map", compute)


@lru_cache(maxsize=1)
def get_injection_table() -> pd.DataFrame:
    """Unit-injection candidates indexed by TEST_NAME: CUTOFF, LOW_UNIT, HIGH_UNIT, BIMODAL_BC,
    BIMODAL_OVERLAP, from kanta_lab_injection's results: the committed snapshot config.INJECTION_RESULTS_FILE,
    updated only by `python -m kanta.refs fetch injection` (pinned in the refs lock).

    Simple tests get CUTOFF=-inf and only HIGH_UNIT set. Split tests are included only when
    both their low and high side are PASS. The file's FAIL rows are read too: a bimodal split's low/high pair can
    have one side FAIL and the other PASS, and the FAIL side's CUTOFF is still needed.
    """

    def compute():
        results = pd.read_csv(
            config.INJECTION_RESULTS_FILE,
            sep="\t",
            usecols=["TEST_NAME", "SUB_DIST", "CUTOFF", "UNIT", "OUTCOME", "BIMODAL_BC", "BIMODAL_OVERLAP"],
            dtype={"TEST_NAME": str, "SUB_DIST": str, "UNIT": str, "OUTCOME": str},
        )

        simple = results[(results["SUB_DIST"] == "all") & (results["OUTCOME"] == "PASS")]
        simple_table = pd.DataFrame(
            {
                "CUTOFF": -np.inf,
                "LOW_UNIT": np.nan,
                "HIGH_UNIT": simple["UNIT"].values,
                "BIMODAL_BC": np.nan,
                "BIMODAL_OVERLAP": np.nan,
            },
            index=simple["TEST_NAME"],
        )

        split = results[results["SUB_DIST"] != "all"]
        low = split[split["SUB_DIST"] == "low"].set_index("TEST_NAME")
        high = split[split["SUB_DIST"] == "high"].set_index("TEST_NAME")
        usable = (low["OUTCOME"] == "PASS") & (high["OUTCOME"] == "PASS")
        split_table = pd.DataFrame(
            {
                "CUTOFF": low["CUTOFF"],
                "LOW_UNIT": low["UNIT"],
                "HIGH_UNIT": high["UNIT"],
                "BIMODAL_BC": low["BIMODAL_BC"],
                "BIMODAL_OVERLAP": low["BIMODAL_OVERLAP"],
            }
        )[usable]

        logger.info(f"[reference_data] injection_table: {len(simple_table)} simple + {len(split_table)} split tests "
                    f"(from {len(results)} result rows, OUTCOME {results['OUTCOME'].value_counts().to_dict()})")
        return pd.concat([simple_table, split_table])

    return _cached("injection_table", compute)


# --- Harmonisation table (kanta_lab_harmonisation DATA/4_BuildHarmonisationTable/harmonisationTable.tsv)
# One row per (TEST_NAME, MEASUREMENT_UNIT); MEASUREMENT_UNIT is the unit after primary injection, before the
# test-name unit fixes. A row gives the fixed UNIT, the OMOP concept, and how to convert into HARMONISED_UNIT.
HARMONISATION_COLUMNS = [
    "mapping_status", "TEST_NAME", "MEASUREMENT_UNIT", "UNIT", "concept_id", "concept_name", "vocabulary_id",
    "has_property", "group_concept_id", "group_concept_name", "HARMONISED_UNIT", "CONVERSION",
]
MAPPED = "MAPPED"  # a row whose concept the engine uses
HARMONISATION_STATUSES = (MAPPED, "NOT-MAPPED", "UNDECIDED", "IGNORE")  # plus "ERROR:<reason>"
# the names before 2026-12 (tables fetched before then): read as the new ones
OLD_STATUS_NAMES = {"APPROVED": MAPPED, "NOT-APPROVED": "NOT-MAPPED"}
_CONVERSION_RE = re.compile(r"^[0-9eE.+*/() X-]+$")


def is_valid_conversion(conversion: str) -> bool:
    """A CONVERSION cell is a plain number or a formula in X made of digits, operators and brackets only (it is
    eval'd, so nothing else may get through)."""
    if conversion in ("", "NA"):
        return True
    try:
        float(conversion)
        return True
    except ValueError:
        return "X" in conversion and bool(_CONVERSION_RE.match(conversion))


def apply_conversion(conversion: str, value: float) -> float:
    """value (in the row's UNIT) -> value in HARMONISED_UNIT: a factor multiplies, a formula is evaluated with
    X = value. The caller has checked is_valid_conversion()."""
    if "X" in conversion:
        return float(eval(conversion.replace(",", ".").replace("X", repr(float(value))), {"__builtins__": {}}))
    return float(conversion) * value


def validate_harmonisation_table(df: pd.DataFrame, source: str = "harmonisationTable.tsv") -> list[str]:
    """Check the table before the engine uses it; raise ValueError on what would make the join wrong, return
    warnings for what only makes some rows unreachable."""
    missing = [c for c in HARMONISATION_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"{source}: missing columns {missing}")
    key = ["TEST_NAME", "MEASUREMENT_UNIT"]
    dup = df.duplicated(key, keep=False)
    if dup.any():
        raise ValueError(f"{source}: {int(dup.sum())} rows share a (TEST_NAME, MEASUREMENT_UNIT) key, "
                         f"e.g. {df.loc[dup, key].iloc[0].tolist()}")
    status = df["mapping_status"]
    bad_status = ~(status.isin(HARMONISATION_STATUSES) | status.str.startswith("ERROR:"))
    if bad_status.any():
        raise ValueError(f"{source}: unknown mapping_status {sorted(status[bad_status].unique())[:5]}")
    bad_conv = ~df["CONVERSION"].map(is_valid_conversion)
    if bad_conv.any():
        raise ValueError(f"{source}: CONVERSION neither a number nor a formula in X: "
                         f"{sorted(df.loc[bad_conv, 'CONVERSION'].unique())[:5]}")
    warnings_ = []
    # The engine lower-cases test names and units; the only upper-case units it makes are its own cleaning outputs
    # (e.g. "neg"/"negat" -> "N" in config.UNIT_REPLACEMENTS / unit_mapping.txt).
    engine_upper = {r for _, r in config.UNIT_REPLACEMENTS if r != "NA" and re.search("[A-Z]", r)}
    engine_upper |= {u for u in get_unit_map().values() if isinstance(u, str) and re.search("[A-Z]", u)}
    upper = df["TEST_NAME"].str.contains("[A-Z]") | (
        df["MEASUREMENT_UNIT"].str.contains("[A-Z]") & ~df["MEASUREMENT_UNIT"].isin(engine_upper))
    if upper.any():
        warnings_.append(f"{int(upper.sum())} keys have upper-case letters the engine never produces, so they can "
                         f"never match, e.g. {df.loc[upper, key].iloc[0].tolist()}")
    mapped_no_concept = (status == MAPPED) & df["concept_id"].isin(["", "0"])
    if mapped_no_concept.any():
        warnings_.append(f"{int(mapped_no_concept.sum())} MAPPED rows have no concept_id")
    return warnings_


def read_harmonisation_table(path: Path | str) -> tuple[pd.DataFrame, list[str]]:
    """Read and validate a harmonisationTable.tsv: (table with empty cells as "NA", warnings). The old status names
    (APPROVED, NOT-APPROVED) are read as the new ones (MAPPED, NOT-MAPPED)."""
    df = pd.read_csv(path, sep="\t", dtype=str, keep_default_na=False, quoting=csv.QUOTE_NONE)
    if "mapping_status" in df.columns:
        df["mapping_status"] = df["mapping_status"].replace(OLD_STATUS_NAMES)
    warns = validate_harmonisation_table(df, Path(path).name)
    return df[HARMONISATION_COLUMNS].replace("", "NA"), warns


@lru_cache(maxsize=4)
def load_harmonisation_table(table_file: Path | str | None = None) -> pd.DataFrame:
    """For scripts: a harmonisationTable.tsv read as the engine reads it. Default: the engine's committed snapshot
    (config.HARMONISATION_TABLE_FILE, pinned in the refs lock)."""
    return read_harmonisation_table(Path(table_file or config.HARMONISATION_TABLE_FILE))[0]


def concept_info_of(t: pd.DataFrame) -> pd.DataFrame:
    """Per concept of a table's MAPPED rows: concept_name, has_property and HARMONISED_UNIT (the most common non-NA
    one), indexed by concept_id."""
    t = t[(t["mapping_status"] == MAPPED) & (t["concept_id"] != "NA")]
    first = t.groupby("concept_id")[["concept_name", "has_property"]].first()
    units = t[t["HARMONISED_UNIT"] != "NA"].groupby("concept_id")["HARMONISED_UNIT"].agg(
        lambda s: s.value_counts().index[0])
    return first.join(units).fillna("NA")


@lru_cache(maxsize=1)
def get_harmonisation_table() -> pd.DataFrame:
    """harmonisationTable.tsv as strings, empty cells as "NA" (the engine's missing value), validated.

    The committed snapshot config.HARMONISATION_TABLE_FILE, updated only by `python -m kanta.refs fetch harmonisation`
    (pinned in the refs lock).
    """

    def compute():
        df, warns = read_harmonisation_table(config.HARMONISATION_TABLE_FILE)
        logger.info(f"[reference_data] harmonisation_table: {len(df)} rows, "
                    f"mapping_status {df['mapping_status'].value_counts().to_dict()}")
        for w in warns:
            logger.warning(f"[reference_data] harmonisation_table: {w}")
        return df

    return _cached("harmonisation_table", compute)


@lru_cache(maxsize=1)
def get_harmonisation_lookup() -> pd.DataFrame:
    """The engine's view of the harmonisation table, indexed by (TEST_NAME, MEASUREMENT_UNIT):

      UNIT                                    the fixed unit (any status)
      harmonization_omop::MAPPING_STATUS      as in the table
      harmonization_omop::OMOP_ID             concept_id if MAPPED, else "0"
      harmonization_omop::OMOP_NAME           concept_name if MAPPED, else "NA"
      harmonization_omop::OMOP_QUANTITY       has_property
      harmonization_omop::VOCABULARY_ID       vocabulary_id (LOINC, SNOMED) if MAPPED, else "NA"
      harmonization_omop::GROUP_CONCEPT_ID    group_concept_id (LOINC group(s), ";"-joined) if MAPPED, else "NA"
      harmonization_omop::GROUP_CONCEPT_NAME  group_concept_name (";"-joined like the ids) if MAPPED, else "NA"
      harmonization_omop::MEASUREMENT_UNIT    HARMONISED_UNIT if MAPPED with a CONVERSION, else "NA"
      harmonization_omop::CONVERSION_FACTOR   CONVERSION if MAPPED, else "NA"
    """

    def compute():
        t = get_harmonisation_table()
        approved = t["mapping_status"] == MAPPED
        converts = approved & (t["CONVERSION"] != "NA")
        out = pd.DataFrame({
            "UNIT": t["UNIT"],
            "harmonization_omop::MAPPING_STATUS": t["mapping_status"],
            "harmonization_omop::OMOP_ID": t["concept_id"].where(approved, "0"),
            "harmonization_omop::OMOP_NAME": t["concept_name"].where(approved, "NA"),
            "harmonization_omop::OMOP_QUANTITY": t["has_property"],
            "harmonization_omop::VOCABULARY_ID": t["vocabulary_id"].where(approved, "NA"),
            "harmonization_omop::GROUP_CONCEPT_ID": t["group_concept_id"].where(approved, "NA"),
            "harmonization_omop::GROUP_CONCEPT_NAME": t["group_concept_name"].where(approved, "NA"),
            "harmonization_omop::MEASUREMENT_UNIT": t["HARMONISED_UNIT"].where(converts, "NA"),
            "harmonization_omop::CONVERSION_FACTOR": t["CONVERSION"].where(converts, "NA"),
        })
        out.index = pd.MultiIndex.from_arrays([t["TEST_NAME"], t["MEASUREMENT_UNIT"]],
                                              names=["TEST_NAME", "MEASUREMENT_UNIT"])
        n_fix = int((t["UNIT"] != t["MEASUREMENT_UNIT"]).sum())
        logger.info(f"[reference_data] harmonisation_lookup: {len(out)} keys, {n_fix} unit fixes, "
                    f"{int(converts.sum())} with a conversion")
        return out

    return _cached("harmonisation_lookup", compute)


@lru_cache(maxsize=1)
def get_convertible_units() -> set[str]:
    """The cleaned units the harmonisation table can convert: MEASUREMENT_UNIT and the fixed UNIT of every MAPPED
    row with a CONVERSION, built from the table at load time. The engine's list of valid units: a unit read from
    free text is kept only if it is in here, and IS_UNIT_VALID says whether a row's unit is."""

    def compute():
        t = get_harmonisation_table()
        rows = t[(t["mapping_status"] == MAPPED) & (t["CONVERSION"] != "NA")]
        units = set(rows["MEASUREMENT_UNIT"]).union(rows["UNIT"]) - {"NA"}
        logger.info(f"[reference_data] convertible_units: {len(units)} units")
        return units

    return _cached("convertible_units", compute)


@lru_cache(maxsize=1)
def get_unit_lookup() -> pd.DataFrame | None:
    """The run's unit lookup, from its own input: every distinct value of the unit column, processed once as the engine
    processes a row's unit up to fix_unit (filter_minimal's whitespace and NA keywords, in polars over the input, then
    fix_unit's cleaning on the distinct values). Indexed by the value fix_unit receives ("unit"), with:
      stripped    after fix_unit's character strip and lower-casing (not logged)
      cleaned     after unit_mapping.txt and UNIT_REPLACEMENTS: the row's MEASUREMENT_UNIT
      how         "unit_map" / "unit_regex" when that step changed the value, else ""
      n_records   rows with that value
      n_people    distinct people with that value
    The column's units with enough records count as units free text may carry (get_known_units()). None when no input
    file is set (outside an engine run)."""
    from kanta.engine.filters.fix_unit import describe_units  # fix_unit imports this module

    def compute():
        if _INPUT_FILE is None:
            return None
        import polars as pl

        raw_col = next(k for k, v in config.COLUMN_ALIASES.items() if v == "MEASUREMENT_UNIT")
        person = next((k for k, v in config.COLUMN_ALIASES.items() if v == "FINNGENID"), "FINNGENID")
        # filter_minimal: remove_spaces (strip, drop all whitespace, missing -> "NA"), then fix_na (NA keywords)
        unit = (
            pl.col(raw_col).cast(pl.String).str.strip_chars().str.replace_all(r"\s", "").fill_null("NA")
        )
        unit = pl.when(unit.is_in(config.NA_KEYWORDS)).then(pl.lit("NA")).otherwise(unit)
        lookup = (
            pl.scan_parquet(_INPUT_FILE)
            .group_by(unit.alias("unit"))
            .agg(pl.len().alias("n_records"), pl.col(person).n_unique().alias("n_people"))
            .collect(engine="streaming")
            .to_pandas()
        )
        described = describe_units(lookup["unit"])
        for col in ("stripped", "cleaned", "how"):
            lookup[col] = described[col].values
        lookup["unit"] = described["unit"].values
        lookup = lookup.sort_values(["n_records", "unit"], ascending=[False, True])  # ties by name: a stable file
        column_units = set(lookup["cleaned"]) - {"NA"}
        logger.info(f"[reference_data] unit_lookup: {len(lookup)} distinct unit values, {len(column_units)} units "
                    f"after cleaning, {len(column_units - get_convertible_units())} of them not convertible")
        return lookup.set_index("unit")[["stripped", "cleaned", "how", "n_records", "n_people"]]

    return _cached("unit_lookup", compute)


@lru_cache(maxsize=1)
def get_known_units() -> set[str]:
    """The cleaned units free text may carry: every unit the harmonisation table lists, whatever the row's status, plus
    the units of the run's unit column (get_unit_lookup(); none outside an engine run) with at least
    config.FREE_TEXT_UNIT_MIN_RECORDS records that are not a bare number. In the 2026-11-30 run a stray `0` in the
    column (11 records) made ~19.7k glucose free texts like "4.7 (0)" read as unit `0`, which then blocked primary
    injection. Numbers the table lists (UCUM `1`) stay."""
    t = get_harmonisation_table()
    units = (set(t["MEASUREMENT_UNIT"]) | set(t["UNIT"])) - {"NA"}
    lookup = get_unit_lookup()
    if lookup is not None:
        n = lookup.groupby("cleaned")["n_records"].sum().drop("NA", errors="ignore")
        n = n[(n >= config.FREE_TEXT_UNIT_MIN_RECORDS) & ~n.index.to_series().str.fullmatch(r"[\d.,]+")]
        units |= set(n.index)
    return units


def concept_names(table_file: Path | str | None = None) -> dict[str, str]:
    """concept_id -> concept_name for scripts, from a harmonisationTable.tsv (default: the engine's local snapshot, see
    load_harmonisation_table()). Every row with a concept, whatever its mapping_status."""
    t = load_harmonisation_table(table_file)
    t = t[~t["concept_id"].isin(["NA", "0"])]
    return dict(zip(t["concept_id"], t["concept_name"]))


@lru_cache(maxsize=1)
def get_pos_text_table() -> pd.Series:
    """(MEASUREMENT_FREE_TEXT, OMOP_ID) -> extracted::IS_POS ("0"/"1") lookup. OMOP_ID config.POS_TEXT_ANY_TEST ("*")
    means any test; a specific OMOP_ID is for texts whose meaning depends on the test.

    MEASUREMENT_FREE_TEXT  OMOP_ID   ->  extracted::IS_POS
    "NEGAT"                *         ->  "0"
    "+"                    3011397   ->  "1"

    Read literally (no NA tokens, no quoting), as the table is written. Fails loud on a table the lookup could go wrong
    on: a missing column, a duplicate (OMOP_ID, text) key (the join would fan out), an IS_POS other than 0 / 1 / NA, a
    DECIDED other than 0 / 1 or a 0/1 value not decided, an OMOP_ID that is neither "*" nor a concept id, a DESC that
    isn't "*" exactly on the any-test rows, or a text starting with a quote. Rows whose IS_POS is NA (reviewed, no
    value) match nothing.
    """

    def compute():
        path = config.POS_TEXT_MAP_FILE
        df = pd.read_csv(path, sep="\t", dtype=str, keep_default_na=False, quoting=csv.QUOTE_NONE)
        omop, text, pos = "harmonization_omop::OMOP_ID", "MEASUREMENT_FREE_TEXT", "extracted::IS_POS"
        need = {omop, text, pos, "DECIDED", "DESC"}
        if need - set(df.columns):
            raise ValueError(f"{path}: missing columns {sorted(need - set(df.columns))}")
        any_test = df[omop] == config.POS_TEXT_ANY_TEST
        checks = [
            (df.duplicated([omop, text], keep=False), "duplicate (OMOP_ID, text) keys"),
            (~df[pos].isin(["0", "1", "NA"]), "IS_POS must be 0, 1 or NA"),
            (~df["DECIDED"].isin(["0", "1"]), "DECIDED must be 0 or 1"),
            ((df[pos] != "NA") & (df["DECIDED"] != "1"), "a 0/1 value is a decision: DECIDED must be 1"),
            (~any_test & ~df[omop].str.fullmatch(r"\d+"), "OMOP_ID must be '*' or a concept id"),
            (any_test != (df["DESC"] == config.POS_TEXT_ANY_TEST), "DESC must be '*' exactly on the any-test rows"),
            (df[text].str.startswith('"'), "a text starting with a quote"),
        ]
        for bad, message in checks:
            if bad.any():
                raise ValueError(f"{path}: {message}, e.g. {df.loc[bad, [omop, text, pos]].values.tolist()[:3]}")
        df = df[df[pos] != "NA"]
        n_any = int((df[omop] == config.POS_TEXT_ANY_TEST).sum())
        logger.info(f"[reference_data] pos_text_table: {n_any} any-test + {len(df) - n_any} test-specific texts")
        return df.set_index([text, omop])[pos]

    return _cached("pos_text_table", compute)


@lru_cache(maxsize=1)
def get_ab_limits() -> pd.DataFrame:
    """Per-OMOP_ID abnormality reference range: LOW_LIMIT/HIGH_LIMIT plus LOW_PROBLEM/HIGH_PROBLEM
    flags, indexed by OMOP_ID. See kanta.learn.abnormality for how it's built.

    OMOP_ID   LOW_LIMIT  HIGH_LIMIT  LOW_PROBLEM  HIGH_PROBLEM
    1002102   -inf       inf         0            0
    1175426   57.0       98.0        0            0
    """

    def compute():
        df = pd.read_csv(
            config.AB_LIMITS_FILE,
            sep="\t",
            dtype=str,
        ).rename(columns={"ID": "harmonization_omop::OMOP_ID"})
        df = df.drop_duplicates(subset="harmonization_omop::OMOP_ID", keep="first").set_index(
            "harmonization_omop::OMOP_ID"
        )
        logger.info(f"[reference_data] ab_limits: {len(df)} OMOP_ID reference ranges")
        return df

    return _cached("ab_limits", compute)


# --- Reference limits from text: the curated table's key and the limits in use, shared with kanta.learn.ref_text_limits
REF_TEXT_OK_STATUSES = ["range", "upper", "lower"]  # statuses that are limits (the others: skip_*, unparsed, bad_order)
REF_TEXT_USE = ("yes", "no", "")  # the decision: used, not used, not decided yet (not used)


def ref_key(s):
    """A raw REFERENCE_RANGE_TEXT (or REFERENCE_RANGE_GROUP) value -> the cleaned text that keys the curated table, None
    when empty: runs of tabs/newlines become one space, double quotes are dropped, the ends are trimmed; '' and 'NA' are
    empty. A row's key is ref_key(text), else ref_key(group); it joins the table with its test name."""
    if s is None or pd.isna(s):
        return None
    s = re.sub(r"[\t\r\n]+", " ", str(s)).replace('"', "").strip()
    return None if s in ("", "NA") else s


def final_limits(d: pd.DataFrame) -> pd.DataFrame:
    """The limits in use per pair of a limits table: final_lower/final_upper = the override, else the parsed limit, on
    pairs with use = yes (NaN on the others). use is the only decision (made with /update-ref); the parse, status and
    flags are what it was made on."""
    use = d["use"].astype(str).str.strip().str.lower()
    lo, hi = (
        pd.to_numeric(d[c].astype(str).str.strip(), errors="coerce").fillna(pd.to_numeric(d[p], errors="coerce"))
        for c, p in (("lower_override", "lower"), ("upper_override", "upper"))
    )
    used = use == "yes"
    return pd.DataFrame({"final_lower": lo.where(used), "final_upper": hi.where(used)}, index=d.index)


@lru_cache(maxsize=1)
def get_text_limits() -> pd.DataFrame:
    """Pairs of the curated reference-limits table with use = yes: (test name, cleaned reference text) -> final_lower,
    final_upper (floats; one of them NaN for a one-sided limit): the override, else the parsed limit. See
    kanta.learn.ref_text_limits (the tally) and the /update-ref skill (the decisions).

    test_name  ref_text   ->  final_lower  final_upper
    b-hkr      0.35-0.46  ->  0.35         0.46
    p-crp      <4         ->  NaN          4.0

    Fails loud on a table the join could fan out on (duplicate keys), keys ref_key() would change, a use other than
    yes/no/empty, a used pair without a limit, or lower > upper. The file is only read, never written.
    """

    def compute():
        path = config.REF_TEXT_LIMITS_FILE
        df = pd.read_csv(path, sep="\t", dtype=str, keep_default_na=False, quoting=3, escapechar="\\")
        need = {"test_name", "ref_text", "lower", "upper", "use", "lower_override", "upper_override"}
        if need - set(df.columns):
            raise ValueError(f"{path}: missing columns {sorted(need - set(df.columns))}")
        key = ["test_name", "ref_text"]
        if df.duplicated(key).any():
            raise ValueError(f"{path}: duplicated test_name x ref_text keys, "
                             f"e.g. {df.loc[df.duplicated(key), key].iloc[0].tolist()}")
        unclean = df["ref_text"].map(ref_key) != df["ref_text"]
        if unclean.any():
            raise ValueError(f"{path}: {unclean.sum()} ref_text values are not ref_key()-clean, "
                             f"e.g. {df.loc[unclean, 'ref_text'].iloc[0]!r}")
        use = df["use"].str.strip().str.lower()
        if not use.isin(REF_TEXT_USE).all():
            raise ValueError(f"{path}: use must be yes, no or empty, got {sorted(set(use) - set(REF_TEXT_USE))[:3]}")
        df[["final_lower", "final_upper"]] = final_limits(df)
        used = use == "yes"
        empty = used & df["final_lower"].isna() & df["final_upper"].isna()
        if empty.any():
            raise ValueError(f"{path}: use = yes without a limit (no parse, no override) for "
                             f"{df.loc[empty, key].values.tolist()[:3]}")
        bad = used & (df["final_lower"] > df["final_upper"])
        if bad.any():
            raise ValueError(f"{path}: final_lower > final_upper for {df.loc[bad, key].values.tolist()[:3]}")
        logger.info(f"[reference_data] text_limits: {int(used.sum())} test name x reference text pairs in use")
        return df[used].set_index(key)[["final_lower", "final_upper"]].astype("float64")

    return _cached("text_limits", compute)


@lru_cache(maxsize=1)
def get_omop_qc() -> pd.DataFrame:
    """Per-OMOP_ID QC threshold rules: SIDE/THRESHOLD/UNIT/QC_NOTES.

    OMOP_ID  THRESHOLD  SIDE  UNIT   QC_NOTES
    3026361  20         >     e12/l  IMPLAUSIBLE_VALUE
    3026361  0.5        <     e12/l  IMPOSSIBLE_VALUE

    UNIT is the unit THRESHOLD was written in; get_compiled_omop_qc() rescales it into the
    OMOP_ID's harmonised unit (the harmonisation table's conversions) before comparing against real values, so
    a rule keeps meaning the same thing if that harmonised unit ever changes. "NA" means
    untracked -- no rescaling is ever attempted for that row.

    Not deduplicated: an OMOP_ID can carry several rules. Some rows are placeholder
    "register as checked" entries with SIDE/THRESHOLD blank.
    """

    def compute():
        df = pd.read_csv(
            config.OMOP_QC_FILE,
            sep="\t",
            usecols=["harmonization_omop::OMOP_ID", "THRESHOLD", "SIDE", "UNIT", "QC_NOTES"],
            dtype=str,
        )
        logger.info(f"[reference_data] omop_qc: {len(df)} rules, {df['SIDE'].isna().sum()} placeholder-only")
        return df

    return _cached("omop_qc", compute)


_QC_LOWER_SIDES = {"<", "<="}
_QC_UPPER_SIDES = {">", ">="}
_QC_POINT_SIDES = {"==", "!="}


def _rescale_qc_threshold(omop_id: str, threshold: float, file_unit: str,
                           conversion: pd.DataFrame, concept_info: pd.DataFrame) -> float | None:
    """Rescale a QC THRESHOLD from file_unit into the OMOP_ID's harmonised unit, with the same
    (concept, unit) conversion a real MEASUREMENT_VALUE in that unit goes through. A threshold
    already written in the harmonised unit stays as it is. Never inverts a formula: with no
    direct conversion, return None (the caller skips the rule and says so).
    """
    if pd.isna(file_unit) or file_unit == "NA":
        return threshold  # untracked unit -- no rescaling has ever applied here

    key = (omop_id, file_unit)
    if key in conversion.index:
        return apply_conversion(conversion.loc[key, "CONVERSION"], threshold)
    if omop_id in concept_info.index and concept_info.loc[omop_id, "HARMONISED_UNIT"] == file_unit:
        return threshold
    return None


@lru_cache(maxsize=1)
def get_compiled_omop_qc():
    """Compile get_omop_qc()'s rule rows into a form filters.qc.flag_omop_qc can apply in one
    vectorized pass, rescaling THRESHOLDs to each OMOP_ID's current canonical unit along the
    way. Backed by the same _cached() disk-pickle as every other loader here, so this (and its
    THRESHOLD rescaling, which can raise) runs exactly once per engine run, not once per worker
    process -- @lru_cache alone would only dedupe within a single process.

    Returns (breakpoints, point_rules, registered_ids):
      - breakpoints: per OMOP_ID, the bins between its limits as an ascending (threshold, note)
        step function with a -inf anchor; note None is the bin that passes. Meant for a single
        grouped pd.merge_asof(..., by=OMOP_ID, direction="backward"). Any number of limits per
        side: a value gets the note of the outermost one it fails (<=0 IMPOSSIBLE_VALUE and
        <1 WRONG_UNIT: -1 is only impossible, 0.4 a wrong unit).
      - point_rules: the (rare) ==/!= rules, which aren't intervals and stay a separate,
        independently OR'd check.
      - registered_ids: every OMOP_ID appearing in the file at all (placeholder or active),
        used for the QC_PASS="1" bulk-registration step.

    Raises ValueError if an OMOP_ID has two limits of one side at the same point (which note?)
    or lower and upper limits that leave no value to pass. A rule whose UNIT has no conversion for its
    OMOP_ID in the harmonisation table is skipped, with a warning listing it.
    """

    def compute():
        rules = get_omop_qc()
        t = get_harmonisation_table()
        # (concept_id, UNIT) -> HARMONISED_UNIT, CONVERSION over the MAPPED rows with a conversion: how a value in
        # UNIT becomes the concept's harmonised value. One answer per key: the first row wins, with a warning.
        conversion = t[(t["mapping_status"] == MAPPED) & (t["CONVERSION"] != "NA") & (t["concept_id"] != "NA")]
        conversion = conversion[["concept_id", "UNIT", "HARMONISED_UNIT", "CONVERSION"]].drop_duplicates()
        conflicts = conversion[conversion.duplicated(["concept_id", "UNIT"], keep=False)]
        if not conflicts.empty:
            logger.warning(f"[reference_data] compiled_omop_qc: {len(conflicts)} harmonisation rows disagree on a "
                           f"(concept, unit) conversion; first kept, e.g. {conflicts.iloc[0].tolist()}")
        conversion = conversion.drop_duplicates(["concept_id", "UNIT"]).set_index(["concept_id", "UNIT"])
        concept_info = concept_info_of(t)

        registered_ids = set(rules["harmonization_omop::OMOP_ID"])
        active = rules.dropna(subset=["SIDE"]).copy()

        active["_threshold_rescaled"] = [
            _rescale_qc_threshold(omop_id, float(threshold), unit, conversion, concept_info)
            for omop_id, threshold, unit in zip(active["harmonization_omop::OMOP_ID"], active["THRESHOLD"], active["UNIT"])
        ]
        unresolved = active["_threshold_rescaled"].isna()
        if unresolved.any():
            skipped = active.loc[unresolved, ["harmonization_omop::OMOP_ID", "SIDE", "THRESHOLD", "UNIT"]]
            logger.warning(
                f"[reference_data] compiled_omop_qc: {len(skipped)} omop_qc.tsv rules skipped, their UNIT has no "
                f"conversion for that OMOP_ID in the harmonisation table:\n{skipped.to_string(index=False)}"
            )
        active = active[~unresolved]

        breakpoint_rows = []
        point_rows = []
        for omop_id, group in active.groupby("harmonization_omop::OMOP_ID"):
            lower = group[group["SIDE"].isin(_QC_LOWER_SIDES)]
            upper = group[group["SIDE"].isin(_QC_UPPER_SIDES)]
            point = group[group["SIDE"].isin(_QC_POINT_SIDES)]

            # where each limit cuts, in the harmonised unit: the first value past a lower one, the first an upper one fails
            ends = sorted(((t if side == "<" else np.nextafter(t, np.inf), note) for side, t, note in
                          zip(lower["SIDE"], lower["_threshold_rescaled"], lower["QC_NOTES"])), key=lambda cut: cut[0])
            starts = sorted(((np.nextafter(t, np.inf) if side == ">" else t, note) for side, t, note in
                            zip(upper["SIDE"], upper["_threshold_rescaled"], upper["QC_NOTES"])), key=lambda cut: cut[0])
            for which, cuts in (("lower", ends), ("upper", starts)):
                for (t, _), (after, _) in zip(cuts, cuts[1:]):
                    if t == after:
                        raise ValueError(f"omop_qc.tsv: OMOP_ID {omop_id} has two {which} limits at {t:g} (in its "
                                         f"harmonised unit): keep one")
            if ends and starts and ends[-1][0] >= starts[0][0]:
                raise ValueError(f"omop_qc.tsv: OMOP_ID {omop_id}: no value can pass, a lower limit ({ends[-1][0]:g}) is "
                                 f"not under an upper one ({starts[0][0]:g})")

            if ends or starts:
                # a lower limit's note holds from the end of the one below it (the first from -inf), then the passing bin
                edges = [-np.inf] + [t for t, _ in ends]
                notes = [note for _, note in ends] + [None]
                breakpoint_rows.extend((omop_id, t, note) for t, note in [*zip(edges, notes), *starts])

            point_rows.extend(
                (omop_id, r["SIDE"], r["_threshold_rescaled"], r["QC_NOTES"])
                for _, r in point.iterrows()
            )

        breakpoints = pd.DataFrame(
            breakpoint_rows, columns=["harmonization_omop::OMOP_ID", "threshold", "note"]
        ).sort_values(["harmonization_omop::OMOP_ID", "threshold"]).reset_index(drop=True)
        point_rules = pd.DataFrame(
            point_rows, columns=["harmonization_omop::OMOP_ID", "SIDE", "THRESHOLD", "QC_NOTES"]
        )

        logger.info(
            f"[reference_data] compiled_omop_qc: {len(breakpoints)} breakpoint rows, "
            f"{len(point_rules)} point rules, {len(registered_ids)} registered OMOP_IDs "
            f"({len(conversion)} (concept, unit) conversions)"
        )
        return breakpoints, point_rules, registered_ids

    return _cached("compiled_omop_qc", compute)


def warm_all() -> None:
    """Load every reference table once, up front, so their log lines come once at
    startup and the per-run pickle cache is populated before any worker process starts.
    """
    get_unit_lookup()
    get_thl_lab_map()
    get_org_codes()
    get_unit_map()
    get_injection_table()
    get_harmonisation_table()
    get_harmonisation_lookup()
    get_convertible_units()
    get_pos_text_table()
    get_ab_limits()
    get_text_limits()
    get_omop_qc()
    get_compiled_omop_qc()
    # not pickle-cached (built from two cached tables), so its count is logged here, once
    logger.info(f"[reference_data] known_units: {len(get_known_units())} units free text may carry")

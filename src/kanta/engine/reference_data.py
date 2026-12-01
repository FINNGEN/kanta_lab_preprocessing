"""Static reference/mapping tables loaded from disk, used by the engine's filters.

Each loader is @lru_cache'd per process, plus a per-run pickle cache (set_cache_dir())
so worker processes can deserialize tables warm_all() already built, instead of
re-parsing them.
"""

import csv
import hashlib
import io
import logging
import os
import pickle
import re
import shutil
import tempfile
import urllib.request
import warnings
from functools import lru_cache
from pathlib import Path
from urllib.error import URLError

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


# Set via set_injection_branch() (by main(), before warm_all() — get_injection_results()'s
# fetch needs this before it runs). Defaults to config.DEFAULT_INJECTION_BRANCH so a standalone
# script importing this module directly (without going through main()) still gets sensible
# behavior, same reasoning as _CACHE_DIR's None-is-fine fallback above.
_INJECTION_BRANCH: str = config.DEFAULT_INJECTION_BRANCH


def set_injection_branch(branch: str) -> None:
    """Point get_injection_results()'s remote fetch at this branch of kanta_lab_injection
    (switchable per run via --injection-branch)."""
    global _INJECTION_BRANCH
    _INJECTION_BRANCH = branch


# Same pattern as _INJECTION_BRANCH: set via set_harmonization_branch() by main() before
# warm_all(); the default keeps standalone scripts (omop_qc, ref_ranges, ...) on the usual branch.
# Only the main process fetches: workers read the pickles warm_all() wrote.
_HARMONIZATION_BRANCH: str = config.DEFAULT_HARMONIZATION_BRANCH


def set_harmonization_branch(branch: str) -> None:
    """Point the harmonisation table's remote fetch (harmonisationTable.tsv) at this branch of
    kanta_lab_harmonisation_public (switchable per run via --harmonization-branch)."""
    global _HARMONIZATION_BRANCH
    _HARMONIZATION_BRANCH = branch


def get_harmonization_branch() -> str:
    """The kanta_lab_harmonisation_public branch this process fetches from."""
    return _HARMONIZATION_BRANCH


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


def _sample_dict(d: dict, n: int = 3) -> dict:
    """First n (key -> value) pairs of d, for printing a content preview in verbose mode."""
    return dict(list(d.items())[:n])


def _refresh_from_remote(
    url: str, local_path: Path, timeout: float = 5.0, strict: bool = False, verbose: bool = False
) -> None:
    """Best-effort refresh of local_path's contents from url.

    Downloads to a temp file first so a failed/partial download never corrupts the
    existing local snapshot. On any failure (no network, timeout, 404, ...), silently
    falls back to whatever is already on disk — unless `strict`, used when a non-default
    branch was asked for: then the failure raises, since the local snapshot is not that branch.
    """
    tmp_path = local_path.with_suffix(local_path.suffix + ".tmp")
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response, open(tmp_path, "wb") as f:
            shutil.copyfileobj(response, f)
        tmp_path.replace(local_path)
        if verbose:
            logger.info(f"[reference_data] refreshed {local_path.name} from {url}")
    except (URLError, OSError) as e:
        if strict:
            raise RuntimeError(
                f"Could not fetch {local_path.name} from {url} ({e}); a non-default branch was "
                "requested, so not falling back to the local snapshot."
            ) from e
        if verbose:
            warnings.warn(f"Could not refresh {local_path.name} from {url} ({e}); using local copy.")
    finally:
        tmp_path.unlink(missing_ok=True)


def read_thl_lab_map(path: Path | str) -> dict[str, str]:
    """A THL codeserver export (";"-delimited, ISO-8859-1) as CodeId -> abbreviation, lowercased with spaces stripped:
    the test name the engine gives a row carrying that national code."""
    df = pd.read_csv(path, sep=";", encoding="latin-1", usecols=["CodeId", "Abbreviation"], dtype=str)
    abbreviation = df["Abbreviation"].fillna("").str.replace(" ", "", regex=False).str.lower()
    return dict(zip(df["CodeId"], abbreviation))


def thl_map_changes(old: dict[str, str], new: dict[str, str]) -> pd.DataFrame:
    """The codes whose test name differs between two THL maps: code, old, new ("" when absent), change (NEW /
    REMOVED / CHANGED)."""
    rows = [(c, old.get(c, ""), new.get(c, ""), "NEW" if c not in old else "REMOVED" if c not in new else "CHANGED")
            for c in sorted(old.keys() | new.keys(), key=lambda c: (len(c), c)) if old.get(c) != new.get(c)]
    return pd.DataFrame(rows, columns=["code", "old", "new", "change"])


def _known_test_names() -> tuple[set[str], set[str] | None]:
    """The test names of the harmonisation table, and of the summaries (None when the file isn't there)."""
    harm = set(get_harmonisation_table()["TEST_NAME"])
    summ = None
    if config.SUMMARY_TEST_FILE.exists():
        summ = set(pd.read_csv(config.SUMMARY_TEST_FILE, sep="\t", usecols=["TEST_NAME"], dtype=str,
                               keep_default_na=False)["TEST_NAME"])
    return harm, summ


def check_thl_update(timeout: float = 15.0) -> None:
    """Download THL's lab code list (config.THL_LAB_ID_ABBREVIATION_URL) and compare its code -> test name mapping
    with the local snapshot (config.THL_LAB_ID_ABBREVIATION_FILE). Other columns (dates, descriptions) are ignored.

      - no download (offline, error): a warning; the run uses the snapshot
      - same mapping: a log line; the snapshot is left as it is
      - changed, but none of the old or new names is in the harmonisation table or the summaries: a warning listing
        the changes; the run uses the new list (the snapshot is overwritten: git shows the change, commit it)
      - changed, and some names are known: the changes are listed and the run stops with an error, unless the
        environment variable config.THL_ACCEPT_ENV is 1 (then it goes on with the new list, as above)
    """
    url, snap = config.THL_LAB_ID_ABBREVIATION_URL, config.THL_LAB_ID_ABBREVIATION_FILE
    with tempfile.TemporaryDirectory() as d:
        fresh = Path(d) / snap.name
        try:
            with urllib.request.urlopen(url, timeout=timeout) as response, open(fresh, "wb") as f:
                shutil.copyfileobj(response, f)
            new = read_thl_lab_map(fresh)
        except (URLError, OSError, ValueError) as e:
            warnings.warn(f"THL lab code list: could not download or read {url} ({e}); using the local snapshot "
                          f"{snap.name}, unchecked.")
            return
        old = read_thl_lab_map(snap)
        changes = thl_map_changes(old, new)
        if changes.empty:
            logger.info(f"[reference_data] THL lab code list: up to date ({len(new)} codes, same mapping as {snap.name})")
            return
        harm, summ = _known_test_names()
        names = lambda r: {n for n in (r.old, r.new) if n}  # noqa: E731
        changes["in_harmonisation"] = [bool(names(r) & harm) for r in changes.itertuples()]
        changes["in_summaries"] = [bool(names(r) & summ) if summ is not None else None for r in changes.itertuples()]
        known = changes["in_harmonisation"] | changes["in_summaries"].fillna(False).astype(bool)
        counts = changes["change"].value_counts().to_dict()
        listing = changes.to_string(index=False, max_rows=60)
        where = "harmonisation table and summaries" if summ is not None else \
            "harmonisation table (no summaries file here)"
        msg = (f"THL lab code list on the codeserver differs from {snap.name}: {counts}; {int(known.sum())} of them "
               f"touch test names in the {where}.\n{listing}")
        if not known.any():
            warnings.warn(msg + f"\nNone touches a known test name: using the new list ({snap.name} updated, commit it).")
        else:
            logger.warning(msg)
            if os.environ.get(config.THL_ACCEPT_ENV) != "1":
                raise RuntimeError(f"THL lab code list changed in ways that touch known test names (listed above): "
                                   f"review them, then rerun with {config.THL_ACCEPT_ENV}=1 to take the new list (or "
                                   f"update {snap} yourself and commit it).")
            logger.warning(f"{config.THL_ACCEPT_ENV}=1: THL changes accepted.")
        shutil.copyfile(fresh, snap)
        logger.info(f"[reference_data] THL lab code list: {snap.name} updated from the codeserver")


@lru_cache(maxsize=1)
def get_thl_lab_map(verbose: bool = False) -> FallbackToKeyDict:
    """National (THL) lab id -> abbreviation mapping, lowercased with spaces stripped (the local snapshot, which
    check_thl_update keeps in line with THL's codeserver at the start of each engine run)."""

    def compute():
        return FallbackToKeyDict(read_thl_lab_map(config.THL_LAB_ID_ABBREVIATION_FILE))

    result = _cached("thl_lab_map", compute)
    if verbose:
        logger.info(f"[reference_data] thl_lab_map: {len(result)} entries loaded, sample {_sample_dict(result)}")
    return result


@lru_cache(maxsize=1)
def get_coding_system_map(
    verbose: bool = False,
) -> tuple[dict[str, tuple[str, str]], dict[str, tuple[str, str]]]:
    """CODING_SYSTEM -> (organization name, maakunta), from config.CODING_SYSTEM_MAP_FILE.

    Returns two dicts with the same (name, maakunta) values, "NA" for an unknown maakunta:
    - by_oid: keyed by the full CODING_SYSTEM OID, for the values the table lists;
    - by_code: keyed by the organization code (Y-tunnus digits) embedded in the OID, for OIDs the
      table doesn't list (e.g. a newer code list year); per code, its most frequent row's values.
    Rows without an organization name (national code lists, undecodable CGI customers, codes not
    found in the register) are left out, so their OIDs map to "NA".
    """

    def compute():
        df = pd.read_csv(
            config.CODING_SYSTEM_MAP_FILE,
            sep="\t",
            usecols=["CODING_SYSTEM", "CNT", "code", "org_name", "maakunta"],
            dtype=str,
            keep_default_na=False,
        )
        df = df[df["org_name"] != ""].copy()
        df["maakunta"] = df["maakunta"].replace("", "NA")
        values = list(zip(df["org_name"], df["maakunta"]))
        by_oid = dict(zip(df["CODING_SYSTEM"], values))
        df["_cnt"] = df["CNT"].astype(int)
        top = df[df["code"] != ""].sort_values("_cnt", ascending=False).drop_duplicates("code")
        by_code = dict(zip(top["code"], zip(top["org_name"], top["maakunta"])))
        return by_oid, by_code

    by_oid, by_code = _cached("coding_system_map", compute)
    if verbose:
        logger.info(
            f"[reference_data] coding_system_map: {len(by_oid)} OIDs, {len(by_code)} org codes loaded, "
            f"sample {_sample_dict(by_oid)}"
        )
    return by_oid, by_code


@lru_cache(maxsize=1)
def get_unit_map(verbose: bool = False) -> dict[str, str]:
    """Raw/dirty MEASUREMENT_UNIT string -> corrected unit, from a manually curated table."""

    def compute():
        df = pd.read_csv(
            config.UNIT_MAP_FILE,
            sep="\t",
            usecols=["OLD_UNIT", "MEASUREMENT_UNIT"],
            dtype=str,
            keep_default_na=False,  # "NA" is a target (a token that is not a unit -> no unit), kept as the string
        )
        return dict(zip(df["OLD_UNIT"], df["MEASUREMENT_UNIT"]))

    result = _cached("unit_map", compute)
    if verbose:
        logger.info(f"[reference_data] unit_map: {len(result)} entries loaded, sample {_sample_dict(result)}")
    return result


@lru_cache(maxsize=1)
def get_injection_results(verbose: bool = False) -> pd.DataFrame:
    """Unit-injection targets from kanta_lab_injection (both PASS and FAIL rows kept).

    Refreshed from INJECTION_REPO_URL_TEMPLATE (branch set via set_injection_branch(), default
    config.DEFAULT_INJECTION_BRANCH) on load; falls back to the local snapshot at
    config.INJECTION_RESULTS_FILE if offline — same fetch-with-fallback mechanism as
    get_harmonisation_table(). The local snapshot doubles as a record of which version was
    actually used for a given run, the same way it does for the harmonisation table.

    Kept because a bimodal split's low/high pair can have one side FAIL and the other PASS —
    the FAIL side's CUTOFF is still needed. Callers must check OUTCOME before using UNIT.
    """

    def compute():
        url = config.INJECTION_REPO_URL_TEMPLATE.format(branch=_INJECTION_BRANCH)
        _refresh_from_remote(
            url,
            config.INJECTION_RESULTS_FILE,
            strict=_INJECTION_BRANCH != config.DEFAULT_INJECTION_BRANCH,
            verbose=verbose,
        )
        return pd.read_csv(
            config.INJECTION_RESULTS_FILE,
            sep="\t",
            usecols=["TEST_NAME", "SUB_DIST", "CUTOFF", "UNIT", "OUTCOME", "BIMODAL_BC", "BIMODAL_OVERLAP"],
            dtype={"TEST_NAME": str, "SUB_DIST": str, "UNIT": str, "OUTCOME": str},
        )

    df = _cached("injection_results", compute)
    if verbose:
        counts = df["OUTCOME"].value_counts().to_dict()
        logger.info(f"[reference_data] injection_results: {len(df)} rows loaded, OUTCOME counts {counts}")
        logger.info(df.head(3).to_string(index=False))
    return df


@lru_cache(maxsize=1)
def get_injection_table(verbose: bool = False) -> pd.DataFrame:
    """Unit-injection candidates indexed by TEST_NAME: CUTOFF, LOW_UNIT, HIGH_UNIT, BIMODAL_BC,
    BIMODAL_OVERLAP.

    Simple tests get CUTOFF=-inf and only HIGH_UNIT set. Split tests are included only when
    both their low and high side are PASS.
    """

    def compute():
        results = get_injection_results(verbose=verbose)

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

        return pd.concat([simple_table, split_table]), len(simple_table), len(split_table)

    table, n_simple, n_split = _cached("injection_table", compute)
    if verbose:
        logger.info(f"[reference_data] injection_table: {n_simple} simple + {n_split} split = {len(table)} tests")
        logger.info(table.head(3).to_string())
    return table


# --- Harmonisation table (kanta_lab_harmonisation_public DATA/4_BuildHarmonisationTable/harmonisationTable.tsv)
# One row per (TEST_NAME, MEASUREMENT_UNIT); MEASUREMENT_UNIT is the unit after primary injection, before the
# test-name unit fixes. A row gives the fixed UNIT, the OMOP concept, and how to convert into HARMONISED_UNIT.
HARMONISATION_COLUMNS = [
    "mapping_status", "TEST_NAME", "MEASUREMENT_UNIT", "UNIT", "concept_id", "concept_name", "vocabulary_id",
    "has_property", "group_concept_id", "group_concept_name", "HARMONISED_UNIT", "CONVERSION",
]
HARMONISATION_STATUSES = ("APPROVED", "NOT-APPROVED", "IGNORE")  # plus "ERROR:<reason>"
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
    try:
        engine_upper |= {u for u in get_unit_map().values() if isinstance(u, str) and re.search("[A-Z]", u)}
    except (OSError, ValueError):
        pass
    upper = df["TEST_NAME"].str.contains("[A-Z]") | (
        df["MEASUREMENT_UNIT"].str.contains("[A-Z]") & ~df["MEASUREMENT_UNIT"].isin(engine_upper))
    if upper.any():
        warnings_.append(f"{int(upper.sum())} keys have upper-case letters the engine never produces, so they can "
                         f"never match, e.g. {df.loc[upper, key].iloc[0].tolist()}")
    approved_no_concept = (status == "APPROVED") & df["concept_id"].isin(["", "0"])
    if approved_no_concept.any():
        warnings_.append(f"{int(approved_no_concept.sum())} APPROVED rows have no concept_id")
    return warnings_


def read_harmonisation_table(path: Path | str) -> tuple[pd.DataFrame, list[str], str]:
    """Read and validate a harmonisationTable.tsv: (table with empty cells as "NA", warnings, sha256 prefix)."""
    path = Path(path)
    raw = path.read_bytes()
    df = pd.read_csv(io.BytesIO(raw), sep="\t", dtype=str, keep_default_na=False, quoting=csv.QUOTE_NONE)
    warns = validate_harmonisation_table(df, path.name)
    return df[HARMONISATION_COLUMNS].replace("", "NA"), warns, hashlib.sha256(raw).hexdigest()[:12]


LEGACY_MAPPING_COLUMNS = {  # the old Usagi mapping table (LABfi.tsv, before harmonisationTable.tsv) -> the new names
    "TEST_NAME_ABBREVIATION": "TEST_NAME", "MEASUREMENT_UNIT": "MEASUREMENT_UNIT",
    "harmonization_omop::OMOP_ID": "concept_id", "harmonization_omop::OMOP_NAME": "concept_name",
    "harmonization_omop::OMOP_QUANTITY": "has_property", "harmonization_omop::MAPPING_STATUS": "mapping_status"}


def read_legacy_mapping_table(path: Path | str) -> pd.DataFrame:
    """The old Usagi mapping table (LABfi.tsv) in the harmonisation table's layout, for scripts looking at a run made
    before the switch: concept, name, quantity and status per (test, unit); no unit fix (UNIT = MEASUREMENT_UNIT) and
    no harmonised unit or conversion (they were in other files), so those are "NA"."""
    df = pd.read_csv(path, sep="\t", dtype=str, keep_default_na=False, quoting=csv.QUOTE_NONE)
    df = df[list(LEGACY_MAPPING_COLUMNS)].rename(columns=LEGACY_MAPPING_COLUMNS).replace("", "NA")
    df["UNIT"] = df["MEASUREMENT_UNIT"]
    for c in HARMONISATION_COLUMNS:
        if c not in df:
            df[c] = "NA"
    return df[HARMONISATION_COLUMNS]


@lru_cache(maxsize=4)
def load_harmonisation_table(table_file: Path | str | None = None) -> pd.DataFrame:
    """For scripts: a harmonisationTable.tsv read as the engine reads it, without any network refresh. Default: the
    engine's local snapshot (config.HARMONISATION_TABLE_FILE), which each engine run refreshes from its branch. An old
    Usagi mapping table (LABfi.tsv, e.g. data/legacy/) is read too (read_legacy_mapping_table: names and quantities
    only), for runs made before the switch."""
    path = Path(table_file or config.HARMONISATION_TABLE_FILE)
    with open(path) as f:
        header = f.readline().rstrip("\n").split("\t")
    if set(LEGACY_MAPPING_COLUMNS) <= set(header):
        logger.info(f"[reference_data] {path.name}: old Usagi mapping table, read for names and quantities only")
        return read_legacy_mapping_table(path)
    return read_harmonisation_table(path)[0]


def concept_conversion_of(t: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(concept_id, UNIT) -> HARMONISED_UNIT, CONVERSION over a table's APPROVED rows with a conversion, and the rows
    that disagree on a key (first kept)."""
    rows = t[(t["mapping_status"] == "APPROVED") & (t["CONVERSION"] != "NA") & (t["concept_id"] != "NA")]
    rows = rows[["concept_id", "UNIT", "HARMONISED_UNIT", "CONVERSION"]].drop_duplicates()
    conflicts = rows[rows.duplicated(["concept_id", "UNIT"], keep=False)]
    return rows.drop_duplicates(["concept_id", "UNIT"], keep="first").set_index(["concept_id", "UNIT"]), conflicts


def concept_info_of(t: pd.DataFrame) -> pd.DataFrame:
    """Per concept of a table's APPROVED rows: concept_name, has_property and HARMONISED_UNIT (the most common non-NA
    one), indexed by concept_id."""
    t = t[(t["mapping_status"] == "APPROVED") & (t["concept_id"] != "NA")]
    first = t.groupby("concept_id")[["concept_name", "has_property"]].first()
    units = t[t["HARMONISED_UNIT"] != "NA"].groupby("concept_id")["HARMONISED_UNIT"].agg(
        lambda s: s.value_counts().index[0])
    return first.join(units).fillna("NA")


def _harmonisation_url() -> str:
    return config.HARMONISATION_TABLE_URL_TEMPLATE.format(branch=_HARMONIZATION_BRANCH)


@lru_cache(maxsize=1)
def get_harmonisation_table(verbose: bool = False) -> pd.DataFrame:
    """harmonisationTable.tsv as strings, empty cells as "NA" (the engine's missing value), validated.

    Refreshed from config.HARMONISATION_TABLE_URL_TEMPLATE (branch from set_harmonization_branch()) on load,
    overwriting the local snapshot config.HARMONISATION_TABLE_FILE; offline, the snapshot is used, unless a
    non-default branch was asked for (then the run stops: the snapshot isn't that branch).
    """

    def compute():
        path = config.HARMONISATION_TABLE_FILE
        _refresh_from_remote(_harmonisation_url(), path,
                             strict=_HARMONIZATION_BRANCH != config.DEFAULT_HARMONIZATION_BRANCH, verbose=verbose)
        df, warns, sha = read_harmonisation_table(path)
        info = {"branch": _HARMONIZATION_BRANCH, "sha256": sha, "rows": len(df),
                "status": df["mapping_status"].value_counts().to_dict(), "warnings": warns}
        return df, info

    df, info = _cached("harmonisation_table", compute)
    if verbose:
        logger.info(f"[reference_data] harmonisation_table: branch {info['branch']}, sha256 {info['sha256']}, "
                    f"{info['rows']} rows, mapping_status {info['status']}")
        for w in info["warnings"]:
            logger.warning(f"[reference_data] harmonisation_table: {w}")
    return df


@lru_cache(maxsize=1)
def get_harmonisation_lookup(verbose: bool = False) -> pd.DataFrame:
    """The engine's view of the harmonisation table, indexed by (TEST_NAME, MEASUREMENT_UNIT):

      UNIT                                    the fixed unit (any status)
      harmonization_omop::MAPPING_STATUS      as in the table
      harmonization_omop::OMOP_ID             concept_id if APPROVED, else "0"
      harmonization_omop::OMOP_QUANTITY       has_property
      harmonization_omop::VOCABULARY_ID       vocabulary_id (LOINC, SNOMED) if APPROVED, else "NA"
      harmonization_omop::GROUP_CONCEPT_ID    group_concept_id (LOINC group(s), ";"-joined) if APPROVED, else "NA"
      harmonization_omop::GROUP_CONCEPT_NAME  group_concept_name (";"-joined like the ids) if APPROVED, else "NA"
      harmonization_omop::MEASUREMENT_UNIT    HARMONISED_UNIT if APPROVED with a CONVERSION, else "NA"
      harmonization_omop::CONVERSION_FACTOR   CONVERSION if APPROVED, else "NA"
    """

    def compute():
        t = get_harmonisation_table()
        approved = t["mapping_status"] == "APPROVED"
        converts = approved & (t["CONVERSION"] != "NA")
        out = pd.DataFrame({
            "UNIT": t["UNIT"],
            "harmonization_omop::MAPPING_STATUS": t["mapping_status"],
            "harmonization_omop::OMOP_ID": t["concept_id"].where(approved, "0"),
            "harmonization_omop::OMOP_QUANTITY": t["has_property"],
            "harmonization_omop::VOCABULARY_ID": t["vocabulary_id"].where(approved, "NA"),
            "harmonization_omop::GROUP_CONCEPT_ID": t["group_concept_id"].where(approved, "NA"),
            "harmonization_omop::GROUP_CONCEPT_NAME": t["group_concept_name"].where(approved, "NA"),
            "harmonization_omop::MEASUREMENT_UNIT": t["HARMONISED_UNIT"].where(converts, "NA"),
            "harmonization_omop::CONVERSION_FACTOR": t["CONVERSION"].where(converts, "NA"),
        })
        out.index = pd.MultiIndex.from_arrays([t["TEST_NAME"], t["MEASUREMENT_UNIT"]],
                                              names=["TEST_NAME", "MEASUREMENT_UNIT"])
        return out

    table = _cached("harmonisation_lookup", compute)
    if verbose:
        n_fix = int((table["UNIT"] != table.index.get_level_values("MEASUREMENT_UNIT")).sum())
        n_conv = int((table["harmonization_omop::CONVERSION_FACTOR"] != "NA").sum())
        logger.info(f"[reference_data] harmonisation_lookup: {len(table)} keys, {n_fix} unit fixes, "
                    f"{n_conv} with a conversion")
    return table


@lru_cache(maxsize=1)
def get_convertible_units(verbose: bool = False) -> set[str]:
    """The cleaned units the harmonisation table can convert: MEASUREMENT_UNIT and the fixed UNIT of every APPROVED
    row with a CONVERSION, built from the table at load time. The engine's list of valid units: a unit read from
    free text is kept only if it is in here, and IS_UNIT_VALID says whether a row's unit is."""

    def compute():
        t = get_harmonisation_table()
        rows = t[(t["mapping_status"] == "APPROVED") & (t["CONVERSION"] != "NA")]
        return set(rows["MEASUREMENT_UNIT"]).union(rows["UNIT"]) - {"NA"}

    result = _cached("convertible_units", compute)
    if verbose:
        logger.info(f"[reference_data] convertible_units: {len(result)} units, sample {sorted(result)[:8]}")
    return result


@lru_cache(maxsize=1)
def get_unit_lookup(verbose: bool = False) -> pd.DataFrame | None:
    """The run's unit lookup, from its own input: every distinct value of the unit column, processed once as the engine
    processes a row's unit up to fix_unit (filter_minimal's whitespace and NA keywords, in polars over the input, then
    fix_unit's cleaning on the distinct values). Indexed by the value fix_unit receives ("unit"), with:
      stripped    after fix_unit's character strip and lower-casing (not logged)
      cleaned     after unit_mapping.txt and UNIT_REPLACEMENTS: the row's MEASUREMENT_UNIT
      how         "unit_map" / "unit_regex" when that step changed the value (logged to _unit.parquet), else ""
      n_records   rows with that value
      n_people    distinct people with that value
    The column's units with enough records count as units free text may carry (get_known_units()). None when no input
    file is set (outside an engine run)."""
    from kanta.engine.filters.fix_unit import _apply_unit_fixes, _strip_unit_chars  # fix_unit imports this module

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
        lookup["unit"] = lookup["unit"].astype(object)
        stripped = _strip_unit_chars(lookup["unit"].copy())
        cleaned, is_mapped = _apply_unit_fixes(stripped)
        lookup["stripped"] = stripped.values
        lookup["cleaned"] = cleaned.values
        lookup["how"] = np.where(
            stripped.values == cleaned.values, "", np.where(is_mapped.values, "unit_map", "unit_regex")
        )
        lookup = lookup.sort_values("n_records", ascending=False)
        return lookup.set_index("unit")[["stripped", "cleaned", "how", "n_records", "n_people"]]

    lookup = _cached("unit_lookup", compute)
    if verbose and lookup is not None:
        column_units = set(lookup["cleaned"]) - {"NA"}
        logger.info(
            f"[reference_data] unit_lookup: {len(lookup)} distinct unit values in {_INPUT_FILE}, "
            f"{len(column_units)} units after cleaning; in the column but not convertible: "
            f"{len(column_units - get_convertible_units())}; free-text units in all (with the table's units): "
            f"{len(get_known_units())}"
        )
    return lookup


@lru_cache(maxsize=1)
def get_known_units(verbose: bool = False) -> set[str]:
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


@lru_cache(maxsize=1)
def get_concept_conversion(verbose: bool = False) -> pd.DataFrame:
    """(OMOP_ID, UNIT) -> HARMONISED_UNIT, CONVERSION over the APPROVED rows with a conversion: how a value in UNIT
    becomes the concept's harmonised value. One answer per key (the table never disagrees with itself today; if
    it ever does, the first row wins and a warning names the key). Used to rescale thresholds written in a unit
    (omop_qc.tsv), and by scripts that need a concept's conversions."""

    def compute():
        return concept_conversion_of(get_harmonisation_table())

    table, conflicts = _cached("concept_conversion", compute)
    if not conflicts.empty:
        logger.warning(f"[reference_data] concept_conversion: {len(conflicts)} rows disagree on a (concept, unit) "
                       f"conversion; first kept, e.g. {conflicts.iloc[0].tolist()}")
    if verbose:
        logger.info(f"[reference_data] concept_conversion: {len(table)} (concept, unit) conversions")
    return table


@lru_cache(maxsize=1)
def get_concept_info(verbose: bool = False) -> pd.DataFrame:
    """Per concept (APPROVED rows): concept_name, has_property and HARMONISED_UNIT (the most common non-NA one),
    indexed by concept_id. For scripts that need names or target units."""

    def compute():
        return concept_info_of(get_harmonisation_table())

    return _cached("concept_info", compute)


def concept_names(table_file: Path | str | None = None) -> dict[str, str]:
    """concept_id -> concept_name for scripts, from a harmonisationTable.tsv (default: the engine's local snapshot, see
    load_harmonisation_table()). Every row with a concept, whatever its mapping_status."""
    t = load_harmonisation_table(table_file)
    t = t[~t["concept_id"].isin(["NA", "0"])]
    return dict(zip(t["concept_id"], t["concept_name"]))


@lru_cache(maxsize=1)
def get_posneg_table(verbose: bool = False) -> dict[str, str]:
    """MEASUREMENT_FREE_TEXT -> extracted::IS_POS ("0"/"1") lookup.

    MEASUREMENT_FREE_TEXT  ->  extracted::IS_POS
    "NEGAT"                ->  "0"
    "Posit."               ->  "1"

    Built as a plain dict so a duplicate key can never fan out a row in df.
    """

    def compute():
        df = pd.read_csv(
            config.POSNEG_MAP_FILE,
            sep="\t",
            usecols=["MEASUREMENT_FREE_TEXT", "extracted::IS_POS"],
            dtype=str,
        ).dropna(subset=["extracted::IS_POS"])
        return dict(zip(df["MEASUREMENT_FREE_TEXT"].drop_duplicates(keep="first"), df["extracted::IS_POS"]))

    result = _cached("posneg_table", compute)
    if verbose:
        logger.info(f"[reference_data] posneg_table: {len(result)} entries loaded, sample {_sample_dict(result)}")
    return result


@lru_cache(maxsize=1)
def get_plus_ab_table(verbose: bool = False) -> pd.Series:
    """(MEASUREMENT_FREE_TEXT, OMOP_ID) -> extracted::IS_POS ("0"/"1") lookup for "+"-style
    results, indexed by the pair since the same text means different things per test.

    MEASUREMENT_FREE_TEXT  OMOP_ID   ->  extracted::IS_POS
    "+"                    3011397   ->  "1"
    "++"                   3014051   ->  "1"

    Rows whose IS_POS isn't "0"/"1" are dropped; duplicate keys keep the first entry so a
    lookup can never fan out a row in df.
    """

    def compute():
        df = pd.read_csv(
            config.PLUS_AB_MAP_FILE,
            sep="\t",
            usecols=["MEASUREMENT_FREE_TEXT", "harmonization_omop::OMOP_ID", "extracted::IS_POS"],
            dtype=str,
            keep_default_na=False,
        )
        df = df[df["extracted::IS_POS"].isin(["0", "1"])]
        df = df.drop_duplicates(subset=["MEASUREMENT_FREE_TEXT", "harmonization_omop::OMOP_ID"], keep="first")
        return df.set_index(["MEASUREMENT_FREE_TEXT", "harmonization_omop::OMOP_ID"])["extracted::IS_POS"]

    result = _cached("plus_ab_table", compute)
    if verbose:
        logger.info(f"[reference_data] plus_ab_table: {len(result)} (free text, OMOP_ID) entries loaded")
    return result


@lru_cache(maxsize=1)
def get_ab_limits(verbose: bool = False) -> pd.DataFrame:
    """Per-OMOP_ID abnormality reference range: LOW_LIMIT/HIGH_LIMIT plus LOW_PROBLEM/HIGH_PROBLEM
    flags, indexed by OMOP_ID. See scripts/abnormality/abnormality.py for how it's built.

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
        return df.drop_duplicates(subset="harmonization_omop::OMOP_ID", keep="first").set_index(
            "harmonization_omop::OMOP_ID"
        )

    df = _cached("ab_limits", compute)
    if verbose:
        logger.info(f"[reference_data] ab_limits: {len(df)} OMOP_ID reference ranges loaded")
        logger.info(df.head(3).to_string())
    return df


# --- Reference limits from text: the curated table's key and verdict, shared with scripts/ref_ranges/ref_text_limits.py
REF_TEXT_OK_STATUSES = ["range", "upper", "lower"]  # statuses that are limits (the others: skip_*, unparsed, bad_order)
REF_TEXT_VERDICT = ["approved", "reason", "final_lower", "final_upper"]  # the columns approve() adds


def ref_key(s):
    """A raw REFERENCE_RANGE_TEXT (or REFERENCE_RANGE_GROUP) value -> the cleaned text that keys the curated table, None
    when empty: runs of tabs/newlines become one space, double quotes are dropped, the ends are trimmed; '' and 'NA' are
    empty. A row's key is ref_key(text), else ref_key(group); it joins the table with its test name."""
    if s is None or pd.isna(s):
        return None
    s = re.sub(r"[\t\r\n]+", " ", str(s)).replace('"', "").strip()
    return None if s in ("", "NA") else s


def approve(d: pd.DataFrame) -> pd.DataFrame:
    """Add the verdict to a limits table: approved yes/no, the reason, and final_lower/final_upper (an override, else
    the parsed limit), filled on approved pairs only.

      use = yes                      approved (a whitelist), if it has a limit
      use = no                       not approved
      use empty, an override set     approved (the override is the decision)
      use empty                      approved when the status is range/upper/lower and no check failed (flags empty)

    reason: use=yes / override / parsed for approved pairs; use=no, use=yes, no limits, the failed checks, or the
    status (skip_*) for the others.
    """
    use = d["use"].astype(str).str.strip().str.lower()
    set_ = [d[c].astype(str).str.strip() != "" for c in ("lower_override", "upper_override")]
    lo, hi = (
        pd.to_numeric(d[c].astype(str).str.strip(), errors="coerce").fillna(pd.to_numeric(d[p], errors="coerce"))
        for c, p in (("lower_override", "lower"), ("upper_override", "upper"))
    )
    has, override = lo.notna() | hi.notna(), set_[0] | set_[1]
    flags = d["flags"].fillna("").astype(str)
    approved = has & ((use == "yes") | ((use == "") & (override | (d["status"].isin(REF_TEXT_OK_STATUSES) & (flags == "")))))
    d["approved"] = np.where(approved, "yes", "no")
    d["reason"] = np.select(
        [approved & (use == "yes"), approved & override, approved, use == "no", use == "yes", use != ""],
        ["use=yes", "override", "parsed", "use=no", "use=yes, no limits", "use=" + use],
        default=np.where(flags != "", flags, d["status"]),  # undecided: the failed checks, else the status (skip_*)
    )
    d["final_lower"], d["final_upper"] = lo.where(approved), hi.where(approved)
    return d


@lru_cache(maxsize=1)
def get_text_limits(verbose: bool = False) -> pd.DataFrame:
    """Approved pairs of the curated reference-limits table: (test name, cleaned reference text) -> final_lower,
    final_upper (floats; one of them NaN for a one-sided limit). See scripts/ref_ranges/ref_text_limits.py.

    test_name  ref_text   ->  final_lower  final_upper
    b-hkr      0.35-0.46  ->  0.35         0.46
    p-crp      <4         ->  NaN          4.0

    The verdict (approved, reason, final_lower, final_upper) is worked out here with approve() from the
    manual columns: a hand edit of `use` takes effect at once. When the file's stored verdict differs (stale after
    such an edit), the file is rewritten with the new one, so every run keeps it in sync; if it can't be written
    (e.g. a read-only image), a warning and the in-memory verdict. Fails loud on a table the join could fan out on
    (duplicate keys), keys ref_key() would change, or lower > upper.
    """

    def compute():
        path = config.REF_TEXT_LIMITS_FILE
        raw = path.read_text()
        df = pd.read_csv(io.StringIO(raw), sep="\t", dtype=str, keep_default_na=False, quoting=3, escapechar="\\")
        need = {"test_name", "ref_text", "status", "flags", "lower", "upper", "use", "lower_override", "upper_override"}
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
        stored = df.reindex(columns=REF_TEXT_VERDICT, fill_value="")
        had_verdict = set(REF_TEXT_VERDICT) <= set(df.columns)
        df = approve(df)  # an existing verdict is overwritten in place
        if not had_verdict:  # a new one goes before the manual columns, as the script writes it
            cols = [c for c in df.columns if c not in REF_TEXT_VERDICT]
            df = df[cols[: cols.index("use")] + REF_TEXT_VERDICT + cols[cols.index("use"):]]
        bad = (df["approved"] == "yes") & (df["final_lower"] > df["final_upper"])
        if bad.any():
            raise ValueError(f"{path}: final_lower > final_upper for {df.loc[bad, key].values.tolist()[:3]}")
        out = df.to_csv(sep="\t", index=False, quoting=csv.QUOTE_NONE, escapechar="\\")
        if out != raw:
            num = lambda s: pd.to_numeric(s, errors="coerce")
            differ = lambda a, b: ~((a.isna() & b.isna()) | (a == b))
            n = int(((df["approved"] != stored["approved"])
                     | differ(df["final_lower"], num(stored["final_lower"]))
                     | differ(df["final_upper"], num(stored["final_upper"]))).sum())
            try:
                tmp = path.with_name(path.name + ".tmp")
                tmp.write_text(out)
                tmp.replace(path)
                logger.warning(f"[reference_data] {path.name}: verdict refreshed ({n} pairs changed); file rewritten")
            except OSError as e:
                logger.warning(f"[reference_data] {path.name}: verdict differs on {n} pairs but the file can't be "
                               f"rewritten ({e}); using the refreshed verdict in memory")
        df = df[df["approved"] == "yes"]
        return df.set_index(key)[["final_lower", "final_upper"]].astype("float64")

    df = _cached("text_limits", compute)
    if verbose:
        logger.info(f"[reference_data] text_limits: {len(df)} approved test name x reference text pairs loaded")
    return df


@lru_cache(maxsize=1)
def get_omop_qc(verbose: bool = False) -> pd.DataFrame:
    """Per-OMOP_ID QC threshold rules: SIDE/THRESHOLD/UNIT/QC_NOTES.

    OMOP_ID  THRESHOLD  SIDE  UNIT   QC_NOTES
    3026361  20         >     e12/l  IMPLAUSIBLE_VALUE
    3026361  0.5        <     e12/l  IMPOSSIBLE_VALUE

    UNIT is the unit THRESHOLD was written in; get_compiled_omop_qc() rescales it into the
    OMOP_ID's harmonised unit (get_concept_conversion()) before comparing against real values, so
    a rule keeps meaning the same thing if that harmonised unit ever changes. "NA" means
    untracked -- no rescaling is ever attempted for that row.

    Not deduplicated: an OMOP_ID can carry several rules. Some rows are placeholder
    "register as checked" entries with SIDE/THRESHOLD blank.
    """

    def compute():
        return pd.read_csv(
            config.OMOP_QC_FILE,
            sep="\t",
            usecols=["harmonization_omop::OMOP_ID", "THRESHOLD", "SIDE", "UNIT", "QC_NOTES"],
            dtype=str,
        )

    df = _cached("omop_qc", compute)
    if verbose:
        logger.info(f"[reference_data] omop_qc: {len(df)} rules loaded, {df['SIDE'].isna().sum()} placeholder-only")
        logger.info(df.head(3).to_string())
    return df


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
def get_compiled_omop_qc(verbose: bool = False):
    """Compile get_omop_qc()'s rule rows into a form filters.qc.flag_omop_qc can apply in one
    vectorized pass, rescaling THRESHOLDs to each OMOP_ID's current canonical unit along the
    way. Backed by the same _cached() disk-pickle as every other loader here, so this (and its
    THRESHOLD rescaling, which can raise) runs exactly once per engine run, not once per worker
    process -- @lru_cache alone would only dedupe within a single process.

    Returns (breakpoints, point_rules, registered_ids):
      - breakpoints: per OMOP_ID, an ascending (threshold, note) step function for the <=1
        lower-bound + <=1 upper-bound rules, with a -inf anchor. Meant for a single grouped
        pd.merge_asof(..., by=OMOP_ID, direction="backward").
      - point_rules: the (rare) ==/!= rules, which aren't intervals and stay a separate,
        independently OR'd check.
      - registered_ids: every OMOP_ID appearing in the file at all (placeholder or active),
        used for the QC_PASS="1" bulk-registration step.

    Raises ValueError if any OMOP_ID has more than one lower-bound or more than one
    upper-bound rule (only <=1 of each is supported) -- a real invariant of today's file
    (verified empirically), not assumed silently. A rule whose UNIT has no conversion for its
    OMOP_ID in the harmonisation table is skipped, with a warning listing it.
    """

    def compute():
        rules = get_omop_qc()
        conversion = get_concept_conversion()
        concept_info = get_concept_info()

        registered_ids = set(rules["harmonization_omop::OMOP_ID"])
        active = rules.dropna(subset=["SIDE"]).copy()

        active["_threshold_rescaled"] = [
            _rescale_qc_threshold(omop_id, float(threshold), unit, conversion, concept_info)
            for omop_id, threshold, unit in zip(active["harmonization_omop::OMOP_ID"], active["THRESHOLD"], active["UNIT"])
        ]
        unresolved = active["_threshold_rescaled"].isna()
        skipped = active.loc[unresolved, ["harmonization_omop::OMOP_ID", "SIDE", "THRESHOLD", "UNIT"]]
        active = active[~unresolved]

        breakpoint_rows = []
        point_rows = []
        for omop_id, group in active.groupby("harmonization_omop::OMOP_ID"):
            lower = group[group["SIDE"].isin(_QC_LOWER_SIDES)]
            upper = group[group["SIDE"].isin(_QC_UPPER_SIDES)]
            point = group[group["SIDE"].isin(_QC_POINT_SIDES)]

            if len(lower) > 1 or len(upper) > 1:
                which = "lower-bound" if len(lower) > 1 else "upper-bound"
                raise ValueError(
                    f"omop_qc.tsv: OMOP_ID {omop_id} has more than one {which} rule -- the "
                    f"compiler only supports at most one of each per OMOP_ID."
                )

            bps = []
            anchor_note = None
            if len(lower):
                r = lower.iloc[0]
                t = r["_threshold_rescaled"]
                anchor_note = r["QC_NOTES"]
                resume_at = t if r["SIDE"] == "<" else np.nextafter(t, np.inf)
                bps.append((resume_at, None))
            if len(upper):
                r = upper.iloc[0]
                t = r["_threshold_rescaled"]
                fail_at = np.nextafter(t, np.inf) if r["SIDE"] == ">" else t
                bps.append((fail_at, r["QC_NOTES"]))

            if bps:
                breakpoint_rows.append((omop_id, -np.inf, anchor_note))
                breakpoint_rows.extend((omop_id, t, note) for t, note in bps)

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

        return breakpoints, point_rules, registered_ids, skipped

    breakpoints, point_rules, registered_ids, skipped = _cached("compiled_omop_qc", compute)
    if len(skipped) and verbose:
        logger.warning(
            f"[reference_data] compiled_omop_qc: {len(skipped)} omop_qc.tsv rules skipped, their UNIT has no "
            f"conversion for that OMOP_ID in the harmonisation table:\n{skipped.to_string(index=False)}"
        )
    if verbose:
        logger.info(
            f"[reference_data] compiled_omop_qc: {len(breakpoints)} breakpoint rows, "
            f"{len(point_rules)} point rules, {len(registered_ids)} registered OMOP_IDs"
        )
    return breakpoints, point_rules, registered_ids


def warm_all(verbose: bool = True) -> None:
    """Load every reference table once, up front, so load/fallback diagnostics print once at
    startup and the per-run pickle cache is populated before any worker process starts.
    """
    check_thl_update()  # stops the run when THL's code list changed known test names: before anything forks
    get_unit_lookup(verbose=verbose)
    get_thl_lab_map(verbose=verbose)
    get_coding_system_map(verbose=verbose)
    get_unit_map(verbose=verbose)
    get_injection_table(verbose=verbose)
    get_harmonisation_table(verbose=verbose)
    get_harmonisation_lookup(verbose=verbose)
    get_concept_conversion(verbose=verbose)
    get_concept_info(verbose=verbose)
    get_convertible_units(verbose=verbose)
    get_posneg_table(verbose=verbose)
    get_plus_ab_table(verbose=verbose)
    get_ab_limits(verbose=verbose)
    get_text_limits(verbose=verbose)
    get_omop_qc(verbose=verbose)
    get_compiled_omop_qc(verbose=verbose)

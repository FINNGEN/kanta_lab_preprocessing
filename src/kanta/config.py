# Shared config across the project: every path the package and the scripts use is defined here.

import os
from pathlib import Path

# Directory for static reference/mapping data files used by the engine's filters.
DATA_DIR = Path(__file__).parent / "engine" / "data"

# The data environment: engine runs, QC runs and work folders (override with KANTA_DATA_ROOT). Each engine run is a
# folder <prefix>_<YYYY_MM_DD>/ under ENGINE_RUNS_DIR (kanta.runs.latest_engine_output finds the latest).
DATA_ROOT = Path(os.environ.get("KANTA_DATA_ROOT", "/mnt/disks/data/kanta"))
ENGINE_RUNS_DIR = DATA_ROOT / "engine"
QC_ROOT = DATA_ROOT / "qc"
TMP_ROOT = DATA_ROOT / "tmp"

# The repository checkout (not in the Docker image) and what has left the secure environment: aggregate tables only,
# every count covering >= 5 people (the target of the privacy scan). published/summaries/ feeds the synthetic data
# (scripts/dev/synthetic), the THL check (kanta.refs check thl) and kanta_lab_harmonisation_public.
REPO_DIR = Path(__file__).resolve().parents[2]
PUBLISHED_DIR = REPO_DIR / "published"
PUBLISHED_SUMMARIES_DIR = PUBLISHED_DIR / "summaries"

# External reference data that only kanta.refs downloads (python -m kanta.refs): pinned in REFS_LOCK_FILE (source,
# sha256, fetch date, freeze date). The engine's own external tables (injection results, harmonisation table, THL lab
# list) stay in DATA_DIR and are pinned in the same lock.
REFS_DIR = Path(__file__).parent / "refs"
REFS_DATA_DIR = REFS_DIR / "data"
REFS_LOCK_FILE = REFS_DIR / "refs.lock.tsv"
# THL's sote organisation register (OID 1.2.246.537.6.202; ';'-separated, ISO-8859-1, gzipped here)
SOTE_REGISTER_FILE = REFS_DATA_DIR / "sote.txt.gz"
# municipality -> maakunta / hyvinvointialue (Statistics Finland), current municipalities
MUNICIPALITY_TO_REGION_FILE = REFS_DATA_DIR / "municipality_to_region.tsv"
# every municipality code since 1990 -> its maakunta (Statistics Finland), for merged-away municipalities
MUNICIPALITY_HISTORY_FILE = REFS_DATA_DIR / "municipality_history.tsv"

# Unit-injection results released by FINNGEN/kanta_lab_injection (data/injection_results.tsv): the committed snapshot,
# pinned in the refs lock. Only `python -m kanta.refs fetch injection [--branch B]` downloads it (from the URL below).
INJECTION_RESULTS_FILE = DATA_DIR / "injection_results.tsv"
INJECTION_REPO_URL_TEMPLATE = (
    "https://raw.githubusercontent.com/FINNGEN/kanta_lab_injection/"
    "refs/heads/{branch}/data/injection_results.tsv"
)
DEFAULT_INJECTION_BRANCH = "dev"

# Start of the local CLIs' output file names (python -m kanta / kanta.intake), e.g. <prefix>_kanta_laboratory_responses_1.0_<date>.parquet;
# --prefix sets it per run (e.g. finngen_R15). The WDL names its files with its own prefix inputs.
DEFAULT_FILE_PREFIX = "finngen_R14"

# Which columns to read from the input file, using the original (pre-alias) column names.
# An empty list means all columns are read.
READ_COLUMNS = []

# Aliases mapping column name from input (dict keys) to a name used in the code (dict values).
# The purpose is to expose easier column names that can be referenced in the data processing code.
# For more column names, check: https://github.com/FINNGEN/Kanta_lab_QC#column-description
COLUMN_ALIASES = {
    "tutkimuskoodistonjarjestelma": "CODING_SYSTEM",
    "paikallinentutkimusnimike_selite": "TEST_NAME_ABBREVIATION",
    "tutkimustulosarvo": "MEASUREMENT_VALUE",
    "tutkimustulosyksikko": "MEASUREMENT_UNIT",
    "tutkimusvastauksentila": "MEASUREMENT_STATUS",
    "tuloksenpoikkeavuus": "TEST_OUTCOME",
    "viitearvoryhma": "REFERENCE_RANGE_GROUP",
    "viitevalialkuarvo": "REFERENCE_RANGE_LOWER_VALUE",
    "viitevalialkuyksikko": "REFERENCE_RANGE_LOWER_UNIT",
    "viitevaliloppuarvo": "REFERENCE_RANGE_UPPER_VALUE",
    "viitevaliloppuyksikko": "REFERENCE_RANGE_UPPER_UNIT",
    "viitevaliteksti": "REFERENCE_RANGE_TEXT",
    "tutkimuksentekotapa":"MEASUREMENT_METHOD",
    "tutkimustulosteksti": "MEASUREMENT_FREE_TEXT",
    "palvelutuottaja_organisaatio": "SERVICE_PROVIDER",
    "_rowid": "ROWID",
}

# Curated reference-limits table: one row per test name x cleaned reference text (kanta.engine.reference_data.ref_key),
# with the limits parsed from the text and the decision: use (yes = used, no, empty = not decided), lower_override,
# upper_override, NOTES. The engine uses the use = yes pairs; the /update-ref skill decides them from a learner tally.
REF_TEXT_LIMITS_FILE = DATA_DIR / "ref_text_limits.tsv"

# Which columns the engine keeps in its own output, and how the release step selects/
# renames/types a curated subset of them for the final release file -- one source of
# truth for both, keyed by the engine's internal (post-alias) column name, in the order
# the engine's own output file keeps them.
#
# Value is (keep, release column name, release dtype[, nullify]):
# - keep: whether this column is also carried into the release file. False means it stays
#   engine-internal only (kept for debugging/QC, dropped before the release file) -- the
#   release name/dtype are still recorded so a future decision to include it doesn't have
#   to be re-derived from scratch.
# - dtype: a pandas dtype string. The generic rule is: replace the literal "NA" sentinel
#   with a real null, then cast to dtype.
# - nullify: optional, defaults to True. False opts a column out of the "NA" -> null step --
#   used where an unmapped/unknown value is itself informative (e.g. TEST_NAME), not missing
#   data. Irrelevant (but still fine to include) when keep=False.
OUTPUT_COLUMNS = {
    # Metadata
    "ROWID": (True, "ROWID", "Int64"),
    "FINNGENID": (True, "FINNGENID", "string"),
    "SEX": (True, "SEX", "string"),
    "EVENT_AGE": (True, "EVENT_AGE", "Float64"),
    "APPROX_EVENT_DATETIME": (True, "APPROX_EVENT_DATETIME", "datetime64[ns, UTC]"),
    # Test name
    "TEST_ID": (True, "TEST_ID", "string"),
    "TEST_ID_IS_NATIONAL": (True, "TEST_ID_IS_NATIONAL", "boolean"),
    "TEST_NAME_ABBREVIATION": (True, "TEST_NAME", "string", False),
    # Values and units, extraction, omop mapping
    "MEASUREMENT_VALUE": (True, "MEASUREMENT_VALUE_CLEANED", "Float64"),
    "MEASUREMENT_UNIT": (True, "MEASUREMENT_UNIT_CLEANED", "string"),
    "IS_VALUE_EXTRACTED": (True, "IS_VALUE_EXTRACTED", "boolean"),
    "IS_UNIT_EXTRACTED": (True, "IS_UNIT_EXTRACTED", "boolean"),
    "harmonization_omop::MEASUREMENT_VALUE": (True, "MEASUREMENT_VALUE_HARMONIZED", "Float64"),
    "harmonization_omop::MEASUREMENT_UNIT": (True, "MEASUREMENT_UNIT_HARMONIZED", "string"),
    "harmonization_omop::IS_UNIT_VALID": (False, "IS_UNIT_VALID", "Int8"),
    "harmonization_omop::OMOP_ID": (True, "OMOP_CONCEPT_ID", "string"),
    "harmonization_omop::OMOP_NAME": (True, "OMOP_CONCEPT_NAME", "string"),
    "harmonization_omop::OMOP_QUANTITY": (True, "OMOP_QUANTITY", "string"),
    "harmonization_omop::MAPPING_STATUS": (False, "MAPPING_STATUS", "string"),
    # the concept's LOINC group(s) from the harmonisation table, ";"-joined when several; APPROVED rows only
    "harmonization_omop::GROUP_CONCEPT_ID": (True, "GROUP_CONCEPT_ID", "string"),
    "harmonization_omop::GROUP_CONCEPT_NAME": (True, "GROUP_CONCEPT_NAME", "string"),
    "harmonization_omop::VOCABULARY_ID": (False, "VOCABULARY_ID", "string"),
    # test outcome, non-numerical results
    "TEST_OUTCOME": (True, "TEST_OUTCOME", "string"),
    "extracted::TEST_OUTCOME_TEXT": (True, "TEST_OUTCOME_TEXT_EXTRACTED", "string"),
    "imputed::TEST_OUTCOME": (True, "TEST_OUTCOME_IMPUTED", "string"),
    "extracted::IS_POS": (True, "OUTCOME_POS_EXTRACTED", "Int8"),
    # QC
    "QC_PASS": (True, "QC_PASS", "Int8"),
    "QC_NOTES": (True, "QC_NOTES", "string"),
    # Misc
    "CODING_SYSTEM": (True, "CODING_SYSTEM_OID", "string"),
    "CODING_SYSTEM_MAP": (True, "CODING_SYSTEM_ORG", "string"),
    "CODING_SYSTEM_MAAKUNTA": (False, "CODING_SYSTEM_MAAKUNTA", "string"),
    "MEASUREMENT_STATUS": (True, "MEASUREMENT_STATUS", "string"),
    "MEASUREMENT_METHOD": (True, "MEASUREMENT_METHOD", "string"),
    "SERVICE_PROVIDER": (True, "SERVICE_PROVIDER_ID", "string"),
    # Reference ranges
    "REFERENCE_RANGE_GROUP": (True, "REFERENCE_RANGE_GROUP", "string"),
    "REFERENCE_RANGE_LOWER_VALUE": (True, "REFERENCE_RANGE_LOW_VALUE", "Float64"),
    "REFERENCE_RANGE_LOWER_UNIT": (True, "REFERENCE_RANGE_LOW_UNIT", "string"),
    "REFERENCE_RANGE_UPPER_VALUE": (True, "REFERENCE_RANGE_HIGH_VALUE", "Float64"),
    "REFERENCE_RANGE_UPPER_UNIT": (True, "REFERENCE_RANGE_HIGH_UNIT", "string"),
    "REFERENCE_RANGE_TEXT": (True, "REFERENCE_RANGE_TEXT", "string"),
    # where the limits come from: "num" (sent by the lab), "text" (filled from the reference text), "NA" (none)
    "REFERENCE_RANGE_SOURCE": (False, "REFERENCE_RANGE_SOURCE", "string"),
    # Sensitive data
    "MEASUREMENT_FREE_TEXT": (False, "MEASUREMENT_FREE_TEXT", "string"),
    # Dumps from source
    "source::MEASUREMENT_VALUE": (False, "MEASUREMENT_VALUE_SOURCE", "string"),
    "source::MEASUREMENT_UNIT": (False, "MEASUREMENT_UNIT_SOURCE", "string"),
    "source::TEST_NAME_ABBREVIATION": (False, "TEST_NAME_SOURCE", "string", False),
    "source::TEST_OUTCOME": (False, "TEST_OUTCOME_SOURCE", "string"),
    # Debugging
    "harmonization_omop::CONVERSION_FACTOR": (False, "CONVERSION_FACTOR", "string"),
    "cleaned-pre-inj::MEASUREMENT_UNIT": (False, "MEASUREMENT_UNIT_PRE_INJ", "string"),
    "cleaned-post-inj::MEASUREMENT_UNIT": (False, "MEASUREMENT_UNIT_POST_INJ", "string"),
    "_rowid_source": (False, "ROWID_SOURCE", "Int64"),
}

# Columns snapshotted into a source::<col> output column immediately after renaming and
# before any filter modifies them, so the raw pre-cleaning value survives in the output.
SOURCE_COLUMNS = ["MEASUREMENT_VALUE", "MEASUREMENT_UNIT", "TEST_NAME_ABBREVIATION",'TEST_OUTCOME']

# Format used to parse APPROX_EVENT_DATETIME (APPROX_EVENT_DAY + "T" + TIME).
DATE_TIME_FORMAT = "%Y-%m-%dT%H:%M"

# Columns of the error table that filters append to when they drop/flag rows.
# ERR is a fixed tag naming which check produced the row (e.g. "DATE"), and
# ERR_VALUE is the specific offending value for that check.
ERR_COLUMNS = ["ROWID", "_rowid_source", "ERR", "ERR_VALUE"]

# Columns to leave untouched when stripping whitespace (e.g. free text, where spaces are
# meaningful), using post-alias (renamed) column names.
COLUMNS_WITH_SPACES = ["MEASUREMENT_FREE_TEXT", "REFERENCE_RANGE_TEXT"]

# Keyword tokens that mean "missing" and get normalized to the literal "NA" string.
# Applies to all columns by default; see NA_KEYWORDS_OVERRIDES for column-specific lists.
NA_KEYWORDS = ["Puuttuu", '""', "TYHJÄ", "_", "NULL", "-1"]

# Per-column override of NA_KEYWORDS, using post-alias (renamed) column names.
# MEASUREMENT_VALUE excludes "-1" since it can be a legitimate measurement value there,
# unlike everywhere else where it signals missingness.
NA_KEYWORDS_OVERRIDES = {
    "MEASUREMENT_VALUE": ["Puuttuu", '""', "TYHJÄ", "_", "NULL"],
}

# MEASUREMENT_STATUS codes considered too problematic to keep the row (AR/LABRA exception
# message classification).
PROBLEMATIC_MEASUREMENT_STATUS = ["K", "W", "X", "I", "D", "P"]

# National (THL) lab id -> abbreviation mapping. Raw THL codeserver export: ";"-delimited,
# ISO-8859-1 encoded, with a "CodeId;Abbreviation;..." header among other columns we don't use.
THL_LAB_ID_ABBREVIATION_FILE = DATA_DIR / "thl_lab_id_abbrv_map.txt"
# The same export on THL's codeserver (Laboratoriotutkimusnimikkeistö, classificationKey=88, versionKey=120), for
# `python -m kanta.refs check thl` / `fetch thl` (the engine only reads the snapshot above).
THL_LAB_ID_ABBREVIATION_URL = (
    "https://koodistopalvelu.kanta.fi/codeserver/pages/download?name=120_1387444168447.txt&pKey=pubfiles0"
)
# Test names seen in the data (the summaries' test x unit table), to tell whether a THL change touches our data
# (kanta.refs check thl, run from a repo checkout); without it the check uses the harmonisation table alone.
SUMMARY_TEST_FILE = PUBLISHED_SUMMARIES_DIR / "summaryTest.tsv"

# tutkimuksentekotapa (MEASUREMENT_METHOD) codes -> short English label.
# Source: THL codeserver classification (CodeId;Abbreviation columns).
MEASUREMENT_METHOD_MAP = {
    "1": "LAB",
    "2": "POC",
    "3": "SELF",
}

# Organisation code (in a CODING_SYSTEM OID) -> organisation name and maakunta, for CODING_SYSTEM_MAP and
# CODING_SYSTEM_MAAKUNTA. Built from the sote register and the municipality tables by kanta.refs.orgs (no data goes
# in), pinned in the refs lock; the engine reads its code, org_name and maakunta columns.
ORG_CODES_FILE = DATA_DIR / "org_codes.tsv.gz"

# Regex fragments (joined with "|") for characters/patterns stripped from
# TEST_NAME_ABBREVIATION.
ABBREVIATION_DELETION_PATTERNS = [
    r"_|\*|#|%",
    r"^\d{4},",
    r",\d{4}$",
]

# (pattern, replacement) pairs applied to TEST_NAME_ABBREVIATION after deletions.
ABBREVIATION_REPLACEMENTS = [
    ("–", "-"),
]

# Manually curated MEASUREMENT_UNIT correction table: raw/dirty unit string -> corrected
# unit. TSV with OLD_UNIT / MEASUREMENT_UNIT, plus SOURCE (regex: a cached regex result; manual: set by hand) and
# NOTES, which the loader ignores. No counts: the file is public.
UNIT_MAP_FILE = DATA_DIR / "unit_mapping.txt"

# Units read from free text (a value followed by a unit, or "<5 mmol/l"): a token is accepted when, cleaned like the
# unit column, it is a unit the run's own unit column carries (reference_data.get_unit_lookup()), or any unit the
# harmonisation table lists (whatever the row's status). The table can only add units: the ones the data has always
# count, so the table never hides a unit from the summaries it is built from.
# The run writes its unit lookup (<prefix>_unit_lookup.tsv) with the units of at least this many people only.
UNIT_LOOKUP_MIN_PEOPLE = 5

# Stray characters stripped from MEASUREMENT_UNIT before mapping/regex fixes.
# "-" is kept: it is part of some spellings (INR-arvo, C-aste), and a unit that is only "-" is mapped in
# unit_mapping.txt, so what happens to it is written down instead of being a side effect of the strip.
UNIT_STRIP_CHARS = [" ", "_", ",", ".", "(", ")", "{", "}", "\\", "?", "!"]

# Ordered (pattern, replacement) regex pairs applied to whatever MEASUREMENT_UNIT values
# UNIT_MAP_FILE didn't already resolve. Order matters: earlier patterns can create the
# text later patterns match on.
UNIT_REPLACEMENTS = [
    (r"(^\*+$|^$)", "NA"),
    (r"(?<!°)\bc\b", "°c"),  # a bare c is Celsius; not after a degree sign (°c would become °°c)
    (r"(^(\b)?\d+(?=e\d+))", ""),
    (r"(à?x?(10)?e0?(?=\d)|x?10(\^|\*)|^\^(?=[0-9]+.?l))", "e"),
    (r"(y|µ)ks(ikkö)?", "u"),
    # y as a mis-encoded µ, only in ymol/l. Was a bare y -> u, which garbled Finnish words (lymf -> lumf, synf -> sunf,
    # tehty -> tehtu) and stopped the synf rule below from matching (/synf. never became u/field).
    (r"^y(?=mol)", "u"),
    (r"µg", "ug"),
    (r"m([a-z]?)µ", "mu"),
    (r"^mµ.?l$", "mu/l"),
    (r"^µ.?l$", "u/l"),
    (r"^u.?l$", "u/l"),
    (r"µmol", "umol"),
    (r"^µmol.?l$", "umol/l"),
    (r"^(µ|u)g.?l$", "ug/l"),
    (r"^(m)?mmo(l)?/", "mmol/"),
    (r"(mo(t|l|i)?(l)?)(?=$)|nol", "mol"),
    (r"^mmol.?(l|i).?$", "mmol/l"),
    (r"krea(t(iniini)?)?", ""),  # creatinine ratios drop the creatinine; whole word (krea alone left kreat -> t)
    (r"^mmol.?mol.?$", "mmol/mol"),
    (r"(^(m)?m(h)?/h$|^mh.?h$)", "mm/h"),
    (r"^.?mg.?l$", "mg/l"),
    # truncated eGFR spellings only: a bare ml/min (e.g. Cockcroft-Gault) and ml/min/kg, ml/min/24h stay as they are
    (r"^ml/min/(1|17|173|173m²|a|m2)?$", "ml/min/173m2"),
    (r"^inr.*$", "inr"),  # any unit starting with inr (inr-arvo, inr-yksikkö, which the yks rule above makes inr-u)
    (r"^mg/lfeu$", "mg/l"),
    (r"^mo(l)?sm/kg.*$", "mosm/kgh2o"),
    (r"(^tilo(s)?$|^(til)osuu(s)$)", "osuus"),
    (r"^pg/sol(y|µ|u)$", "pg"),  # pg per cell (MCH) is pg; before the kpl rule, which made it pg/u
    (r"(kopio(t)?(a)?|klp|sol(y|µ|u)|sol(y|µ|u)a|pisteet)", "kpl"),
    (r"(n(ä)?kö(ke)?k(enttä|entt)?|s(y|µ)n(fält|f)?$)", "nk"),
    (r"(^(kpla)/nk|^kpl.?nk$|/nk$)", "kpl/nk"),
    (r"^.*ti(i)?t(t)?er(i)?.*$", "titre"),
    (r"^elia(u|µ)", "eliau"),
    (r"^eliau/m$", "eliau/ml"),
    (r"^a(u|µ)/ml$", "au/ml"),
    (r"(gulos(t.*)$|gulo)", "gstool"),
    (r"((u|µ)g/g(\s+)?stool|(u|µ)g/g(f)?)", "ug/g"),
    (r"(^promil(l)?$|^o/oo$)", "promille"),
    (r"(^negat$|^neg$)", "N"),
    (r"(^pos$|^\+$)", "NA"),  # a positive grade (1+..4+) written in the unit column: not a unit
    (r"^p.?g$", "pg"),
    (r"^f.?l$", "fl"),
    (r"\/\/", "/"),
    (r"(c)?aste(c)?", "aste"),
    (r"sek", "s"),
    (r"ve/", "responseequivalent/"),
    (r"^ve$", "responseequivalent"),
    (r"aru", "au"),
    (r"liter", "l"),
    (r"(/d$|/vrk$)", "/24h"),
    (r"nk$", "field"),
    (r"kpl", "u"),
    (r"(lausunto|lomake)", "form"),
    (r"indeksi", "index"),
    (r"arvio", "estimate"),
    (r"suhde(luku)?", "ratio"),  # suhdeluku = ratio (number): suhde alone left ratioluku
    (r"krt", "times"),
    (r"/100le(uk)$", "/100leuk"),
    (r"/l(/|)?(4|37c|ph7|ph74)+", "/l"),
    (r"nmol(bce)?/mmol", "nmol/mmol"),
    (r"^ku/l$", "u/ml"),
    (r"^pg/ml$", "ng/l"),
    (r"^(µ|u)g/ml$", "mg/l"),
    (r"(^\s+$|^$)", "NA"),
]

# TEST_OUTCOME codes rewritten to their standard AR/LABRA equivalent. Every other raw
# value (including e.g. "POS"/"NEG") passes through unchanged.
TEST_OUTCOME_MAP = {
    "<": "L",
    ">": "H",
}

# The harmonisation table of FINNGEN/kanta_lab_harmonisation_public: one row per (TEST_NAME, MEASUREMENT_UNIT after
# primary injection) with the unit fix, the OMOP concept and the conversion into the harmonised (UCUM) unit: the
# committed snapshot, pinned in the refs lock. Only `python -m kanta.refs fetch harmonisation [--branch B]` downloads it.
HARMONISATION_TABLE_FILE = DATA_DIR / "harmonisationTable.tsv"
HARMONISATION_TABLE_URL_TEMPLATE = (
    "https://raw.githubusercontent.com/FINNGEN/kanta_lab_harmonisation_public/"
    "refs/heads/{branch}/DATA/4_BuildHarmonisationTable/harmonisationTable.tsv"
)
DEFAULT_HARMONIZATION_BRANCH = "kanta_v4_matchtogeneratedname_wip"

# Free-text prefixes stripped from the start of MEASUREMENT_FREE_TEXT before numeric extraction.
FREE_TEXT_RESULT_STRINGS = [
    "tutkimuksentulos:",
    "resultat:",
    "provresultat:",
    "tutkimuksen tulos:",
    "tulos:",
    "vastaus:",
]

# (pattern, replacement) pairs applied to MEASUREMENT_FREE_TEXT before numeric extraction.
FREE_TEXT_MEASUREMENT_REPLACEMENTS = [
    (r"\*", ""),
    (r",", "."),
]

# A value with a time point in brackets, then an optional unit: glucose tolerance series and the like ("6.1 (2h)",
# "5.4 (0)", "5.9(2t)", "7.2 (120') mmol/l"; R15 ~51k glucose rows, without a value before). Matched on the free text
# after the prefixes and replacements above (so "," is already "."). Only a bare time fits in the brackets: 0, <n>h /
# <n>t (tunti), <n>' (minutes); "(2h p.p.)", "(ei paasto)", "(08:00)" or a second value like HbA1c "7.2 (55)" don't.
# The time is appended to the test name (p-gluk -> p-gluk-120min), so these rows get their own injection and mapping.
FREE_TEXT_TIME_POINT_RE = r"^(-?\d+(?:\.\d+)?)\s*\(\s*(0|\d+(?:\.\d+)?\s*[ht]|\d+\s*')\s*\)\s*(.*)$"
FREE_TEXT_TIME_POINT_SUFFIX = "-{minutes}min"

# A unit of the run's own unit column counts as a unit free text may carry only with at least this many records
# (summed over the raw spellings that clean to it); the harmonisation table's units count whatever their count.
FREE_TEXT_UNIT_MIN_RECORDS = 100

# Tokens in MEASUREMENT_FREE_TEXT that signal an out-of-range comparison (Finnish "yli"/"alle"
# mean "over"/"under" and get normalized to ">"/"<").
STATUS_INDICATORS = ("<", ">", "yli", "alle")

# (OMOP_ID, free text) -> pos/neg (extracted::IS_POS) mapping, reviewed by hand. OMOP_ID "*" (POS_TEXT_ANY_TEST): the
# text means the same on every test (pos/neg texts, e.g. "NEGAT" -> "0"). A specific OMOP_ID: the meaning depends on
# the test ("+"-style results, e.g. "+" on a urine test strip -> "1"). Only rows with IS_POS "0"/"1" are used; an NA
# row was reviewed and left without a value.
POS_TEXT_MAP_FILE = DATA_DIR / "pos_text_mapping.tsv"
POS_TEXT_ANY_TEST = "*"

# Per-OMOP_ID abnormality reference range: LOW_LIMIT/HIGH_LIMIT plus LOW_PROBLEM/HIGH_PROBLEM
# flags (whether crossing that limit is itself a problem, e.g. "L*" vs "L").
AB_LIMITS_FILE = DATA_DIR / "abnormality_estimation.table.tsv"

# Per-OMOP_ID QC threshold rules: SIDE ("<"/"<="/">"/"==") + THRESHOLD flags
# harmonization_omop::MEASUREMENT_VALUE as a QC failure, tagged with QC_NOTES (e.g.
# "IMPLAUSIBLE_VALUE"). A row can carry multiple rules; some rows are placeholder
# "register this OMOP_ID as checked" entries with no SIDE/THRESHOLD at all.
OMOP_QC_FILE = DATA_DIR / "omop_qc.tsv"

# (TEST_OUTCOME, extracted::IS_POS) pairs considered a logical conflict (e.g. a categorical
# "Normal" outcome alongside a text-extracted positive result) -> QC_PASS flagged as failed.
OUTCOME_MISMATCH = [("N", "1"), ("A", "0")]

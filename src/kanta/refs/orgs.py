"""The organisation-code table the engine names coding systems with (config.ORG_CODES_FILE, org_codes.tsv.gz), built
from the committed THL sote register and the municipality tables only: no data goes in, so it changes only when one of
those inputs (or the rules below) changes. `python -m kanta.refs fetch sote` (or a municipality table) rebuilds it and
updates its lock row; `python -m kanta.refs fetch org_codes` rebuilds it alone, after a change to the rules here.

One row per organisation code, every code in the register plus MANUAL_ORGS:
    code  org_name  maakunta  how  sector  municipality  region_reason  sote_id

code: the Y-tunnus digits as they appear in an OID (1.2.246[.537].10.<code>...), leading zeros stripped, old-form 7-digit
codes completed with their check digit (kanta.engine.filters.filter_minimal.complete_old_form_code: the same rule the
engine extracts codes with). The engine (filter_minimal.get_coding_map) looks every CODING_SYSTEM up by its code.

Lookup of a code, first hit wins (how):
  org_root  a register entry whose OrganizationId carries the code: the root entry 1.2.246.10.<code>.10.0 when there is
            one, else that code's top-level entry
  ytunnus   the register's A:Y-Tunnus column: organisations registered under an older OID code, e.g.
            Keski-Uudenmaan hyvinvointialue (OID code 28449694, Y-tunnus 3221340-6)
  manual    MANUAL_ORGS below: organisations missing from the register
maakunta (region_reason): `regional` only if the organisation is public (A:Sektori 1), not a lab serving several regions
(MULTI_REGION_LABS), and its municipality (A:Sijainti kunta) maps to a maakunta via municipality_to_region.tsv
(municipality_history.tsv for merged municipalities); otherwise empty, with multi_region_lab / not_public /
no_municipality.
"""
import csv
import gzip
import io

from kanta import config
from kanta.engine.filters.filter_minimal import OID_ORG_CODE, complete_old_form_code
from kanta.refs import lock as refs_lock

INPUTS = ("sote", "municipality_to_region", "municipality_history")
COLUMNS = ["code", "org_name", "maakunta", "how", "sector", "municipality", "region_reason", "sote_id"]

MULTI_REGION_LABS = {"24838684": "NordLab", "21261066": "ISLAB"}
# code -> (name, sector, maakunta): organisations the register doesn't have (dissolved kuntayhtymät reached through
# CGI, a few private companies). Private ones need no maakunta: they don't get a region anyway.
MANUAL_ORGS = {
    "19025988": ("Sastamalan perusturvakuntayhtymä", "1", "Pirkanmaa"),
    "1577530": ("Etelä-Pirkanmaan terveydenhuollon kuntayhtymä", "1", "Pirkanmaa"),
    "9335990": ("Sisä-Savon seutuyhtymä", "1", "Pohjois-Savo"),
    "26174551": ("Pihlajalinna Oyj", "2", None),
    "6538773": ("Pihlajalinna Etelä-Savo Oy", "2", None),
    "26771567": ("Negen Oy", "2", None),
}


def norm_code(code: str) -> str:
    return complete_old_form_code(code).lstrip("0")


def _rank(r):
    lvl = r["HierarchyLevel"] or ""
    return (not r["OrganizationId"].endswith(".10.0"), int(lvl) if lvl.isdigit() else 99)


def _keep_best(index, key, r, entry):
    if key and (key not in index or _rank(r) < index[key][0]):
        index[key] = (_rank(r), entry)


def read_register(sote_bytes: bytes):
    """(by_code, by_yt): code -> (rank, (OrganizationId, name, sector digit, municipality code)), per code the .10.0 root
    entry first, then the lowest hierarchy level. Read as csv.DictReader reads THL's ';'-separated ISO-8859-1 export
    (a row with an unquoted ';' in a name keeps its first fields)."""
    text = gzip.decompress(sote_bytes) if sote_bytes[:2] == b"\x1f\x8b" else sote_bytes
    by_code, by_yt = {}, {}
    for r in csv.DictReader(io.StringIO(text.decode("iso-8859-1")), delimiter=";"):
        oid = r["OrganizationId"]
        name = (r["LongName"] or "").strip() or (r["Abbreviation"] or "").strip()
        entry = (oid, name, (r["A:Sektori"] or " ")[0], (r["A:Sijainti kunta"] or "").split(" ")[0])
        m = OID_ORG_CODE.match(oid)
        _keep_best(by_code, m and norm_code(m.group(1)), r, entry)
        yt = (r["A:Y-Tunnus"] or "").replace("-", "").strip()
        _keep_best(by_yt, yt.isdigit() and yt.lstrip("0"), r, entry)
    return by_code, by_yt


def read_municipalities():
    with open(config.MUNICIPALITY_TO_REGION_FILE, encoding="utf-8") as f:
        muni = {r["MunicipalityCode"]: r["Maakunta"] for r in csv.DictReader(f, delimiter="\t")}
    with open(config.MUNICIPALITY_HISTORY_FILE, encoding="utf-8") as f:
        old = {r["MunicipalityCode"]: r["Maakunta"] for r in csv.DictReader(f, delimiter="\t")}
    return muni, old


def region(code, sector, mcode, muni, old, maakunta=None):
    """(maakunta or "", region_reason) of a resolved organisation."""
    if code in MULTI_REGION_LABS:
        return "", "multi_region_lab"
    if sector != "1":
        return "", "not_public"
    mk = maakunta or muni.get(mcode) or old.get(mcode)
    return (mk, "regional") if mk else ("", "no_municipality")


def build_rows(sote_bytes: bytes, muni: dict, old: dict) -> list[dict]:
    by_code, by_yt = read_register(sote_bytes)
    rows = []
    for code in sorted(set(by_code) | set(by_yt) | set(MANUAL_ORGS), key=lambda c: (len(c), c)):
        if code in by_code or code in by_yt:
            how = "org_root" if code in by_code else "ytunnus"
            oid, name, sector, mcode = (by_code if how == "org_root" else by_yt)[code][1]
            mk, reason = region(code, sector, mcode, muni, old)
        else:
            how, (name, sector, manual_mk), oid, mcode = "manual", MANUAL_ORGS[code], "", ""
            mk, reason = region(code, sector, None, muni, old, manual_mk)
        clean = lambda s: str(s or "").translate({9: " ", 10: " ", 13: " "})  # noqa: E731 (names as THL wrote them, no tabs or newlines)
        rows.append(dict(code=code, org_name=clean(name), maakunta=mk, how=how, sector=sector.strip(),
                         municipality=mcode, region_reason=reason, sote_id=oid))
    return rows


def build() -> bytes:
    """org_codes.tsv.gz's bytes from the committed inputs (checked against the refs lock first). The same inputs always
    give the same bytes (rows sorted by code, gzip without a timestamp)."""
    from kanta.refs.sources import gzip_bytes
    refs_lock.verify(INPUTS)
    muni, old = read_municipalities()
    rows = build_rows(config.SOTE_REGISTER_FILE.read_bytes(), muni, old)
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=COLUMNS, delimiter="\t", lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return gzip_bytes(buf.getvalue().encode("utf-8"))


def source_text(lock: dict) -> str:
    """The lock's source field of org_codes: the inputs it was built from, by their sha256."""
    return "kanta.refs.orgs from " + " ".join(f"{n}@{lock[n]['sha256'][:12]}" for n in INPUTS)

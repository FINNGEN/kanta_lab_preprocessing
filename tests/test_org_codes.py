"""Coding systems -> organisation and maakunta: the engine's lookup by organisation code
(filters/filter_minimal.get_coding_map, on config.ORG_CODES_FILE) and the table's builder (kanta.refs.orgs, from THL's
sote register and the municipality tables only)."""

import gzip

import pandas as pd
import pytest

from kanta import config
from kanta.engine import reference_data
from kanta.engine.filters.filter_minimal import get_coding_map
from kanta.sp import coding_system_org_code
from kanta.refs import orgs
from kanta.refs import lock as refs_lock
from kanta.refs.sources import gzip_bytes

# a few rows in the format kanta.refs.orgs writes (only code, org_name and maakunta matter to the engine)
TABLE = [
    # code, org_name, maakunta
    ("32213166", "Pohjois-Savon hyvinvointialue", "Pohjois-Savo"),
    ("23925196", "Fimlab Laboratoriot Oy", ""),
    ("2012566", "HELSINGIN KAUPUNKI", "Uusimaa"),
    ("1322394", "Euran kunta", "Satakunta"),
    ("1323223", "Eurajoen kunta", "Satakunta"),  # a code no OID in an earlier run had listed: named all the same
    ("7777777", "", ""),  # a register row without a name: not used
]


@pytest.fixture(autouse=True)
def org_table(tmp_path, monkeypatch):
    path = tmp_path / "org_codes.tsv.gz"
    df = pd.DataFrame(TABLE, columns=["code", "org_name", "maakunta"]).reindex(columns=orgs.COLUMNS).fillna("")
    path.write_bytes(gzip_bytes(df.to_csv(sep="\t", index=False).encode()))
    monkeypatch.setattr(config, "ORG_CODES_FILE", path)
    monkeypatch.setattr(reference_data, "_CACHE_DIR", None)
    reference_data.get_org_codes.cache_clear()
    yield
    reference_data.get_org_codes.cache_clear()


@pytest.mark.parametrize("coding_system, code", [
    ("1.2.246.10.32213166.6.3.2024", "32213166"),
    ("1.2.246.537.10.15675350.6.3.2019", "15675350"),
    ("1.2.246.10.0132239.10.201022", "1322394"),  # old form: check digit added, leading zero dropped
    ("1.2.246.537.10.3575029.12.2.10.1102012566.6.17", "2012566"),  # CGI customer "11" + "02012566"
    ("1.2.246.537.10.3575029.12.2.10.1119025988.6.17", "19025988"),
    ("1.2.246.537.10.3575029.12.2.10.29872365.6.17", None),  # CGI customer that doesn't decode
    ("1.2.246.537.6.3.2006", None),
    ("NA", None),
])
def test_org_code(coding_system, code):
    assert coding_system_org_code(coding_system) == code


def test_get_coding_map():
    cases = {
        "1.2.246.10.32213166.6.3.2024": ("Pohjois-Savon hyvinvointialue", "Pohjois-Savo"),
        "1.2.246.10.32213166.6.3.2031": ("Pohjois-Savon hyvinvointialue", "Pohjois-Savo"),  # any year: by code
        "1.2.246.10.32213166.10.1.1.6.3.2024": ("Pohjois-Savon hyvinvointialue", "Pohjois-Savo"),  # a unit's OID
        "1.2.246.10.23925196.6.3.2016": ("Fimlab Laboratoriot Oy", "NA"),  # private: no maakunta
        "1.2.246.537.10.3575029.12.2.10.1102012566.6.17": ("HELSINGIN KAUPUNKI", "Uusimaa"),
        "1.2.246.10.0132239.10.201022": ("Euran kunta", "Satakunta"),  # old form, by code
        "1.2.246.10.1323223.6.3.2014": ("Eurajoen kunta", "Satakunta"),
        "1.2.246.10.7777777.6.3.2014": ("NA", "NA"),  # in the table without a name
        "1.2.246.537.10.3575029.12.2.10.29872365.6.17": ("NA", "NA"),  # CGI customer that doesn't decode
        "1.2.246.10.99999999.6.3.2024": ("NA", "NA"),  # not in the register
        "1.2.246.537.6.3.2006": ("NA", "NA"),
        "NA": ("NA", "NA"),
    }
    df = pd.DataFrame({"CODING_SYSTEM": pd.Series([*cases, None], dtype="string")})
    out = get_coding_map(df)
    assert out["CODING_SYSTEM"].tolist()[:-1] == list(cases)  # OID kept as is
    got = list(zip(out["CODING_SYSTEM_MAP"], out["CODING_SYSTEM_MAAKUNTA"]))
    assert got == [*cases.values(), ("NA", "NA")]


def test_get_coding_map_empty():
    out = get_coding_map(pd.DataFrame({"CODING_SYSTEM": pd.Series([], dtype="string")}))
    assert {"CODING_SYSTEM_MAP", "CODING_SYSTEM_MAAKUNTA"} <= set(out.columns) and out.empty


def test_coding_system_map_release_columns():
    """The organization name goes to the release (CODING_SYSTEM_ORG); the maakunta stays engine-only."""
    assert config.OUTPUT_COLUMNS["CODING_SYSTEM_MAP"][:2] == (True, "CODING_SYSTEM_ORG")
    assert config.OUTPUT_COLUMNS["CODING_SYSTEM_MAAKUNTA"][0] is False


# --- the builder --------------------------------------------------------------------------------------------------

SOTE_HEAD = ["OrganizationId", "Abbreviation", "LongName", "HierarchyLevel", "A:Sektori", "A:Sijainti kunta",
             "A:Y-Tunnus"]
SOTE_ROWS = [
    # a city: its root entry names it, a unit of it (other municipality, lower level) doesn't
    ("1.2.246.10.12345672.10.1.1", "Lab", "Testin kunta, laboratorio", "3", "1 Julkinen", "999 Muu", "1234567-2"),
    ("1.2.246.10.12345672.10.0", "Testin k", "Testin kunta", "1", "1 Julkinen", "837 Tampere", "1234567-2"),
    # no root entry: the top-level entry of the code
    ("1.2.246.10.22222222.10.5", "", "Alayksikkö", "2", "1 Julkinen", "091 Helsinki", ""),
    ("1.2.246.10.22222222.10.5.1", "", "Ala-alayksikkö", "3", "1 Julkinen", "091 Helsinki", ""),
    # registered under another OID code: found by its Y-tunnus
    ("1.2.246.10.28449694.10.0", "", "Uusi hyvinvointialue", "1", "1 Julkinen", "245 Kerava", "3221340-6"),
    # old-form OID code (7 digits with a leading zero): completed with its check digit
    ("1.2.246.10.0132239.10.0", "", "Euran kunta", "1", "1 Julkinen", "050 Eura", ""),
    ("1.2.246.10.24838684.10.0", "", "NordLab", "1", "1 Julkinen", "564 Oulu", ""),  # lab of several regions
    ("1.2.246.10.23925196.10.0", "", "Fimlab Laboratoriot Oy", "1", "2 Yksityinen", "837 Tampere", ""),
    ("1.2.246.10.33333333.10.0", "", "Vanha kunta", "1", "1 Julkinen", "001 Lakkautettu", ""),  # merged away
    ("1.2.246.10.44444444.10.0", "", "Kunnaton kuntayhtymä", "1", "1 Julkinen", "", ""),
    ("1.2.246.10.55555555.10.0", "Lyhyt", "", "1", "2 Yksityinen", "", ""),  # no long name: the abbreviation
]
MUNI = {"837": "Pirkanmaa", "091": "Uusimaa", "245": "Uusimaa", "050": "Satakunta", "564": "Pohjois-Pohjanmaa",
        "999": "Lappi"}
MUNI_OLD = {"001": "Varsinais-Suomi"}


def built():
    text = ";".join(SOTE_HEAD) + "\n" + "".join(";".join(r) + "\n" for r in SOTE_ROWS)
    rows = orgs.build_rows(gzip_bytes(text.encode("iso-8859-1")), MUNI, MUNI_OLD)
    return {r["code"]: r for r in rows}


@pytest.mark.parametrize("code, name, maakunta, how, reason", [
    ("12345672", "Testin kunta", "Pirkanmaa", "org_root", "regional"),  # the root entry, not the unit
    ("22222222", "Alayksikkö", "Uusimaa", "org_root", "regional"),
    ("32213406", "Uusi hyvinvointialue", "Uusimaa", "ytunnus", "regional"),
    ("28449694", "Uusi hyvinvointialue", "Uusimaa", "org_root", "regional"),
    ("1322394", "Euran kunta", "Satakunta", "org_root", "regional"),
    ("24838684", "NordLab", "", "org_root", "multi_region_lab"),
    ("23925196", "Fimlab Laboratoriot Oy", "", "org_root", "not_public"),
    ("33333333", "Vanha kunta", "Varsinais-Suomi", "org_root", "regional"),
    ("44444444", "Kunnaton kuntayhtymä", "", "org_root", "no_municipality"),
    ("55555555", "Lyhyt", "", "org_root", "not_public"),
    ("19025988", "Sastamalan perusturvakuntayhtymä", "Pirkanmaa", "manual", "regional"),
    ("26174551", "Pihlajalinna Oyj", "", "manual", "not_public"),
])
def test_build_rows(code, name, maakunta, how, reason):
    r = built()[code]
    assert (r["org_name"], r["maakunta"], r["how"], r["region_reason"]) == (name, maakunta, how, reason)


def test_build_rows_sorted_and_complete():
    codes = list(built())
    assert codes == sorted(codes, key=lambda c: (len(c), c))
    assert set(orgs.MANUAL_ORGS) <= set(codes) and "1234567" not in codes  # Y-tunnus 1234567-2 is the OID code


def test_committed_table_matches_a_rebuild():
    """org_codes.tsv.gz is exactly what kanta.refs.orgs builds from the committed register and municipality tables
    (so nobody edits it by hand), and every input matches the refs lock."""
    refs_lock.verify(("org_codes", *orgs.INPUTS))
    committed = refs_lock.file_of(refs_lock.read_lock()["org_codes"]).read_bytes()
    assert orgs.build() == committed, "rebuild it with `python -m kanta.refs fetch org_codes`"
    head = gzip.decompress(committed).split(b"\n", 1)[0].decode().split("\t")
    assert head == orgs.COLUMNS


def test_fetching_an_input_rebuilds_org_codes(tmp_path, monkeypatch, capsys):
    """`kanta.refs fetch municipality_to_region --from-file` (on copies in tmp_path) rewrites the input, rebuilds
    org_codes.tsv.gz from it, updates both lock rows, and verify then passes; a hand edit of org_codes makes it fail."""
    import shutil
    from kanta.refs import __main__ as refs_cli
    lock = refs_lock.read_lock()
    for name in ("org_codes", *orgs.INPUTS):
        dst = tmp_path / lock[name]["path"]
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(refs_lock.file_of(lock[name]), dst)
    keep = {n: lock[n] | {"frozen_from": ""} for n in ("org_codes", *orgs.INPUTS)}  # the rebuild, not the freeze
    lock_file = tmp_path / "refs.lock.tsv"
    refs_lock.write_lock(keep, lock_file)
    monkeypatch.setattr(config, "REFS_LOCK_FILE", lock_file)
    monkeypatch.setattr(refs_lock, "PACKAGE_DIR", tmp_path)
    for attr, name in (("SOTE_REGISTER_FILE", "sote"), ("MUNICIPALITY_TO_REGION_FILE", "municipality_to_region"),
                       ("MUNICIPALITY_HISTORY_FILE", "municipality_history")):
        monkeypatch.setattr(config, attr, tmp_path / lock[name]["path"])
    # Helsinki (091) moved to another maakunta: HELSINGIN KAUPUNKI (code 2012566) follows
    muni = pd.read_csv(config.MUNICIPALITY_TO_REGION_FILE, sep="\t", dtype=str, keep_default_na=False)
    muni.loc[muni["MunicipalityCode"] == "091", "Maakunta"] = "Testimaa"
    new_file = tmp_path / "municipality_to_region_new.tsv"
    muni.to_csv(new_file, sep="\t", index=False)
    assert refs_cli.main(["fetch", "municipality_to_region", "--from-file", str(new_file), "--show", "0"]) == 0
    assert "org_codes" in capsys.readouterr().out
    rows = pd.read_csv(tmp_path / lock["org_codes"]["path"], sep="\t", dtype=str, keep_default_na=False)
    assert rows.set_index("code").loc["2012566", "maakunta"] == "Testimaa"
    new_lock = refs_lock.read_lock()
    assert new_lock["org_codes"]["sha256"] != lock["org_codes"]["sha256"]
    assert new_lock["municipality_to_region"]["sha256"][:12] in new_lock["org_codes"]["source"]
    assert refs_cli.main(["verify"]) == 0
    # a hand edit (lock updated to match) is caught: it isn't what the inputs build
    path = tmp_path / lock["org_codes"]["path"]
    path.write_bytes(gzip_bytes(gzip.decompress(path.read_bytes()).replace(b"Testimaa", b"Muumaa")))
    new_lock["org_codes"]["sha256"] = refs_lock.sha256(path)
    refs_lock.write_lock(new_lock, lock_file)
    assert refs_cli.main(["verify"]) == 1

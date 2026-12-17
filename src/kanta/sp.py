#!/usr/bin/env python3
"""The Service Provider (SP) rule: name each SERVICE_PROVIDER, and give it its region, by the coding systems its rows carry.

SERVICE_PROVIDER is a pseudonym, so an SP is named after the organisation most of its rows' coding systems belong to
(CODING_SYSTEM_MAP in the engine output, from src/kanta/engine/data/org_codes.tsv.gz),
e.g. HUS-yhtymä, HELSINGIN KAUPUNKI. Except: when that organisation has no maakunta of its own (a private company such
as Fimlab, a lab serving several regions such as NordLab) and the SP has a region, the SP is named after the region
instead, e.g. "Pirkanmaa" for an SP whose rows carry Fimlab's and Pirkanmaa's coding systems. A real OID
(1.2.246[.537].10.<code>...) is named from org_codes.tsv.gz by its organisation code first.

The SP's region: among its rows whose organisation has a maakunta
(CODING_SYSTEM_MAAKUNTA), the top maakunta (pct_maakunta: its share of those rows); the SP has a region when those
regional rows are at least --region-min of its rows with an organisation (pct_regional), so a nationwide private
chain with a few stray municipal rows has none.

Used by the QC portal (kanta.qc_portal: the same Labels), so the names agree everywhere; it can also take
kanta_sp_names.tsv (--sp-names) instead of counting the organisations itself.

Input: the engine output parquet. Writes --out/kanta_sp_names.tsv, one row per SP with at least one row with an
organisation (the others are named "SP …<tail>"):
  SERVICE_PROVIDER    the pseudonym
  name                the name (organisation or region), without the tail
  label               the name as the reports print it: at most 28 characters, then " …" and the pseudonym's last 6
  named_after         organisation | region | oid
  top_org             the top coding-system organisation; top_org_pct its share of the SP's rows with an organisation
  top_org_regional    whether that organisation has a maakunta of its own
  maakunta            the SP's region (empty when it has none); pct_maakunta and pct_regional as above
  top_maakunta        the top maakunta among its regional rows, also when under --region-min
  n_org_rows          the SP's rows with an organisation
The file holds pseudonyms and row counts: it stays on the data side (not for publishing).

Usage (the pipeline's sp_names step)
-----
  python -m kanta.report.sp_names [--input <engine_output>.parquet] [--out DIR]
"""
import re
from pathlib import Path

import pandas as pd
from kanta import config

ORG_MAP = config.ORG_CODES_FILE
ORG_CODE = re.compile(r"^1\.2\.246\.(?:537\.)?10\.(\d+)\.")
# engine output column names first, then the release's
SP_COLS = ("SERVICE_PROVIDER", "SERVICE_PROVIDER_ID")
ORG_COLS = ("CODING_SYSTEM_MAP", "CODING_SYSTEM_ORG")
MK_COLS = ("CODING_SYSTEM_MAAKUNTA",)
OUT_NAME = "kanta_sp_names.tsv"
COLUMNS = ["SERVICE_PROVIDER", "name", "label", "named_after", "top_org", "top_org_pct", "top_org_regional",
           "maakunta", "pct_maakunta", "pct_regional", "top_maakunta", "n_org_rows"]


# --- The organisation code in an OID: the engine names coding systems with it (CODING_SYSTEM_MAP), kanta.refs.orgs
# keys org_codes.tsv.gz by it.
# Coding systems hosted by CGI (org code 3575029) embed the customer organization as "11" + its
# Y-tunnus digits, usually zero-padded to 8, e.g. "...3575029.12.2.10.1102012566.6.17" -> "2012566"
# (Helsinki). Customer numbers of another form can't be decoded and stay unmapped.
CGI_CODING_SYSTEM = re.compile(r"^1\.2\.246\.537\.10\.3575029\.12\.2\.10\.(\d+)\.6\.17$")
CGI_CUSTOMER = re.compile(r"^110?(\d{7,8})$")
# Other organization OIDs: the code is the arc after the root
OID_ORG_CODE = re.compile(r"^1\.2\.246\.(?:537\.)?10\.(\d+)")


def ytunnus_check_digit(body: str) -> int | None:
    """Check digit of a 7-digit Y-tunnus body (weights 7,9,10,5,8,4,2, mod 11); None if no valid one exists."""
    remainder = sum(int(d) * w for d, w in zip(body, (7, 9, 10, 5, 8, 4, 2))) % 11
    if remainder == 1:
        return None
    return 0 if remainder == 0 else 11 - remainder


def complete_old_form_code(code: str) -> str:
    """Old-form OIDs embed the 7-digit Y-tunnus body without its check digit, keeping the leading zero
    (e.g. "1.2.246.10.0132239.10.0": 0132239 -> Y-tunnus 0132239-4). OID arcs normally have no leading
    zeros, so a 7-digit code starting with 0 is completed to the current form used by the mapping table:
    body + check digit, leading zeros stripped ("0132239" -> "1322394"). Other codes are returned as is."""
    if len(code) == 7 and code.startswith("0") and code.isdigit():
        check = ytunnus_check_digit(code)
        if check is not None:
            return (code + str(check)).lstrip("0")
    return code


def coding_system_org_code(coding_system: str) -> str | None:
    """Organization code (Y-tunnus digits, no leading zeros) embedded in a CODING_SYSTEM OID: the CGI
    customer for CGI-hosted systems, else the arc after 1.2.246.10. / 1.2.246.537.10. (old-form codes
    completed); None if there is none (not an organization OID, or an undecodable CGI customer)."""
    m = CGI_CODING_SYSTEM.match(coding_system)
    if m:
        customer = CGI_CUSTOMER.match(m.group(1))
        return customer.group(1).lstrip("0") if customer else None
    m = OID_ORG_CODE.match(coding_system)
    return complete_old_form_code(m.group(1)).lstrip("0") if m else None


def sql_str(x):
    return "'" + str(x).replace("'", "''") + "'"


def org_counts_sql(inp, types):
    """The duckdb query for the SP x organisation x maakunta row counts (k_sp, org, mk, n) over the whole input, given
    the input's column types; None when it has no SP or organisation column."""
    csp = next((c for c in SP_COLS if c in types), None)
    corg = next((c for c in ORG_COLS if c in types), None)
    cmk = next((c for c in MK_COLS if c in types), None)
    if not (csp and corg):
        return None
    mk = f"""nullif(nullif(trim(cast("{cmk}" as varchar)), ''), 'NA')""" if cmk else "cast(null as varchar)"
    return (f"""select "{csp}" k_sp, "{corg}" org, {mk} mk, count(*) n from read_parquet({sql_str(inp)})
                where "{corg}" is not null and "{corg}" not in ('NA', '') group by all""")


def org_counts(con, inp):
    """SP x organisation x maakunta row counts over the whole input (one group-by: few groups, little memory)."""
    types = {r[0]: r[1] for r in con.sql(f"describe select * from read_parquet({sql_str(inp)})").fetchall()}
    q = org_counts_sql(inp, types)
    if q is None:
        raise SystemExit(f"{inp}: needs one of {SP_COLS} and one of {ORG_COLS}")
    return con.sql(q).df()


def _pct(x):
    return None if x is None or pd.isna(x) else round(100 * float(x), 2)


class Labels:
    """SP -> name (see the module docstring). Fed with (k_sp, org, n[, mk]) counts through add_orgs (the whole input's
    first, then a per-OMOP table only fills gaps), or loaded from kanta_sp_names.tsv with from_tsv.
    self.region: SP -> (top maakunta, pct_maakunta, pct_regional) as fractions; REGION_MIN: the regional share under
    which the SP has no region (region_people.py reads the result, kanta_sp_names.tsv)."""
    REGION_MIN = 0.05

    def __init__(self, org_map=ORG_MAP):
        self.code, self.org, self.region, self.top_regional, self.top_pct, self.n = {}, {}, {}, {}, {}, {}
        if org_map and Path(org_map).exists():
            m = pd.read_csv(org_map, sep="\t", dtype=str, usecols=["code", "org_name"]).dropna()
            self.code = dict(zip(m["code"], m["org_name"]))

    def add_orgs(self, orgs):
        """Names (and regions) for the SPs not named yet, from an (k_sp, org, n[, mk]) table."""
        if orgs is None or not len(orgs):
            return
        o = orgs[~orgs["org"].isin(["NA", ""])].copy()
        o["mk"] = o["mk"].where(~o["mk"].isin(["NA", ""])) if "mk" in o.columns else None
        o = o.groupby(["k_sp", "org"], as_index=False, dropna=False).agg(n=("n", "sum"), mk=("mk", "first"))
        for sp, g in o.groupby("k_sp"):
            if sp in self.org:
                continue
            g = g.sort_values(["n", "org"], ascending=[False, True])
            tot = g["n"].sum()
            self.org[sp] = g["org"].iloc[0].replace("_", " ")
            self.top_pct[sp] = float(g["n"].iloc[0] / tot)
            self.n[sp] = int(tot)
            self.top_regional[sp] = bool(pd.notna(g["mk"].iloc[0]))  # its top organisation has a maakunta
            reg = g[g["mk"].notna()]
            if len(reg):
                by = reg.groupby("mk")["n"].sum().sort_values(ascending=False)
                self.region[sp] = (by.index[0], float(by.iloc[0] / by.sum()), float(reg["n"].sum() / tot))

    @classmethod
    def from_tsv(cls, path, org_map=ORG_MAP):
        """The Labels of an kanta_sp_names.tsv (this script's output)."""
        self = cls(org_map)
        t = pd.read_csv(path, sep="\t", dtype=str, keep_default_na=False)
        for r in t.itertuples(index=False):
            sp = r.SERVICE_PROVIDER
            if r.top_org:
                self.org[sp] = r.top_org
                self.top_pct[sp] = float(r.top_org_pct) / 100 if r.top_org_pct else None
                self.top_regional[sp] = r.top_org_regional == "True"
            if r.n_org_rows:
                self.n[sp] = int(r.n_org_rows)
            if r.top_maakunta:
                self.region[sp] = (r.top_maakunta, float(r.pct_maakunta) / 100, float(r.pct_regional) / 100)
        return self

    @staticmethod
    def name(kind, key):
        """A plain dimension value as a label ("NA" for missing); used by sp_qc.py for the non-SP dimensions."""
        if key is None or (isinstance(key, float) and pd.isna(key)) or str(key) in ("", "None", "nan", "<NA>"):
            return "NA"
        return str(key)

    def named(self, raw):
        """(name, named_after) of the SP, or (None, None) when it has no organisation at all."""
        raw = str(raw)
        code = ORG_CODE.match(raw)
        if code and self.code.get(code.group(1)):
            return self.code[code.group(1)], "oid"
        # its top organisation, unless that one has no region (private, or serving several regions) and the SP has one
        reg = None if self.top_regional.get(raw, True) else self.region_name(raw)
        if reg:
            return reg, "region"
        return (self.org[raw], "organisation") if raw in self.org else (None, None)

    def sp(self, raw):
        """The label the reports print: the name (at most 28 characters), " …" and the pseudonym's last 6."""
        if raw is None or (isinstance(raw, float) and pd.isna(raw)):
            return "SP NA"
        raw = str(raw)
        org = self.named(raw)[0]
        return f"{org[:28]} …{raw[-6:]}" if org else f"SP …{raw[-6:]}"

    def region_name(self, raw):
        """The SP's maakunta when its regional rows are >= REGION_MIN of its rows with an organisation (else None)."""
        reg = self.region.get(raw)
        return reg[0] if reg and reg[2] >= self.REGION_MIN else None

    def table(self):
        """One row per SP with an organisation: the kanta_sp_names.tsv columns, largest SPs first."""
        rows = []
        for sp in self.org:
            name, after = self.named(sp)
            reg = self.region.get(sp)
            region = self.region_name(sp)
            rows.append({"SERVICE_PROVIDER": sp, "name": name, "label": self.sp(sp), "named_after": after,
                         "top_org": self.org[sp], "top_org_pct": _pct(self.top_pct.get(sp)),
                         "top_org_regional": self.top_regional.get(sp), "maakunta": region,
                         "pct_maakunta": _pct(reg[1]) if reg else None, "pct_regional": _pct(reg[2]) if reg else None,
                         "top_maakunta": reg[0] if reg else None, "n_org_rows": self.n.get(sp)})
        t = pd.DataFrame(rows, columns=COLUMNS)
        return t.sort_values(["n_org_rows", "SERVICE_PROVIDER"], ascending=[False, True], na_position="last")


def write_tsv(df, path):
    """Plain TSV, empty for missing, written atomically."""
    tmp = Path(str(path) + ".part")
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("\t".join(df.columns) + "\n")
        for row in df.itertuples(index=False):
            f.write("\t".join("" if v is None or (not isinstance(v, str) and pd.isna(v)) else str(v) for v in row) + "\n")
    tmp.replace(path)

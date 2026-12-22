"""Every municipality code Statistics Finland has used since 1990, with its maakunta: the content of
config.MUNICIPALITY_HISTORY_FILE, fetched by `python -m kanta.refs fetch municipality_history`.

One row per municipality code:
    MunicipalityCode  MunicipalityName  LastYear  MaakuntaCode  Maakunta
LastYear is the last classification year the code is valid in (the current year for existing municipalities), and
the maakunta is the one the municipality belonged to in that year, translated to today's maakunnat (only Itä-Uusimaa,
merged into Uusimaa in 2011, needed that). A municipality that was merged away keeps the maakunta its area was in
when it was merged (Statistics Finland's own assignment, not its successor's; these tables don't say which
municipality it was merged into).

The maakunta of every register unit's municipality, current or merged away (kanta.refs.orgs). Source: the Statistics
Finland classification service (API below, the default; the old host data.stat.fi no longer resolves, seen 2026-12-18:
a lock row that still names it needs `fetch municipality_history --url <API>` once), the yearly
municipality -> maakunta correspondence tables (kunta_1_<year>#maakunta_1_<year>) and the municipality classifications
(kunta_1_<year>) for the names. Standard library only.
"""
import csv, io, json, re, time, urllib.request

API = "https://api.stat.fi/classificationservice/open/api/classifications/v2"
# Maakunta codes no longer in use -> their current maakunta.
OLD_MAAKUNTA = {"20": "01"}  # Itä-Uusimaa, merged into Uusimaa on 1.1.2011


def get(api, path):
    req = urllib.request.Request(f"{api.rstrip('/')}/{path}", headers={"User-Agent": "kanta-lab-preprocessing/refs"})
    with urllib.request.urlopen(req, timeout=300) as r:
        return json.loads(r.read().decode("utf-8"))


def code_of(local_id):
    return local_id.split("/")[1]


def item_names(api, classification):
    """code -> Finnish name of a classification's items."""
    items = get(api, f"classifications/{classification}/classificationItems?content=data&meta=max&lang=fi")
    return {i["code"]: i["classificationItemNames"][0]["name"] for i in items}


def history_tsv(api: str = API) -> bytes:
    """The table, as the TSV bytes to store, from the classification service at api (the lock's source, recorded)."""
    tables = [t["localId"] for t in get(api, "correspondenceTables?content=data&meta=max&lang=fi&pageSize=2000")]
    # one municipality -> maakunta table per municipality year, preferring the maakunta classification of the same year
    by_year = {}
    for t in sorted(tables):
        m = re.fullmatch(r"kunta_1_(\d{4})0101#maakunta_1_(\d{4})\d{4}", t)
        if m and (m.group(1) not in by_year or m.group(1) == m.group(2)):
            by_year[m.group(1)] = t
    if not by_year:
        raise SystemExit("no municipality -> maakunta tables found")
    print(f"{len(by_year)} yearly municipality -> maakunta tables, {min(by_year)}-{max(by_year)}")

    last = {}  # municipality code -> (year, maakunta code)
    for year, table in sorted(by_year.items()):
        for x in get(api, f"correspondenceTables/{table.replace('#', '%23')}/maps?content=data&meta=max&lang=fi"):
            last[code_of(x["sourceLocalId"])] = (year, code_of(x["targetLocalId"]))
        time.sleep(0.1)

    # municipality names in each code's last year; current maakunta names from the newest maakunta classification
    names = {}
    for year in sorted({y for y, _ in last.values()}):
        year_names = item_names(api, f"kunta_1_{year}0101")
        names.update({c: year_names[c] for c, (y, _) in last.items() if y == year and c in year_names})
        time.sleep(0.1)
    newest_maakunta = by_year[max(by_year)].split("#")[1]
    maakunnat = item_names(api, newest_maakunta)

    rows, unknown = [], set()
    for code, (year, mk) in sorted(last.items()):
        mk = OLD_MAAKUNTA.get(mk, mk)
        if mk not in maakunnat:
            unknown.add(mk)
            continue
        rows.append({"MunicipalityCode": code, "MunicipalityName": names.get(code, ""), "LastYear": year,
                     "MaakuntaCode": mk, "Maakunta": maakunnat[mk]})
    if unknown:
        raise SystemExit(f"maakunta codes not in {newest_maakunta} and not in OLD_MAAKUNTA: {sorted(unknown)}")

    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(rows[0]), delimiter="\t", lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    current = sum(r["LastYear"] == max(by_year) for r in rows)
    print(f"{len(rows)} municipality codes ({current} valid in {max(by_year)}, {len(rows) - current} merged away)")
    return buf.getvalue().encode("utf-8")

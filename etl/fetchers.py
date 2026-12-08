"""Live Tier 1 federal dataset downloaders for mothball-data ETL.

Populates `work_dir/<source>/` from official federal REST/GIS/bulk endpoints:
  - FEMA USA Structures (ArcGIS FeatureServer, filtered to non-residential >= 450 sq ft)
  - EIA Form 860 (official annual ZIP -> Plant + Generator Retired sheets -> CSV)
  - CMS Provider of Services (dynamic discovery via data.cms.gov/data.json -> CSV)
  - USACE FUDS (ArcGIS FeatureServer/1 point layer)
  - EPA Brownfields & Superfund (OEI FRS_INTERESTS ACRES + SEMS)
  - SEC EDGAR Form ABS-EE (EFTS search + EX-102 CMBS XML download)
  - NCES Common Core of Data (Urban Institute Education Data API closed schools)
  - STB / FRA Abandoned Rail Corridors (USDOT BTS NTAD Rail Network Lines NET in {'A','X'})
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import gzip
import io
import json
import logging
import os
from pathlib import Path
import re
import threading
import time
from typing import Iterable, Optional
import urllib.error
import urllib.parse
import urllib.request
import zipfile

try:
    import requests
    from requests.adapters import HTTPAdapter
except ImportError:  # pragma: no cover - stdlib fallback for minimal environments
    requests = None  # type: ignore[assignment]
    HTTPAdapter = None  # type: ignore[assignment]

from etl.counties import ABBR_TO_STATE_FIPS, ABBR_TO_STATE_NAME, ABBR_TO_STATE_SLUG
from etl.sources.cinema_treasures import parse_cinema_treasures_html
from etl.sources.epa_brownfields import EPA_BROWNFIELDS_ARCGIS_URL
from etl.sources.fema_structures import FEMA_ARCGIS_ENDPOINT
from etl.sources.gnis_historical import GNIS_HISTORICAL_ZIP_URL
from etl.sources.hifld_prisons import HIFLD_PRISONS_ENDPOINT
from etl.sources.msha_mines import MSHA_MINES_ZIP_URL
from etl.sources.stb_rail import BTS_ABANDONED_RAIL_ENDPOINT
from etl.sources.usace_fuds import USACE_FUDS_ARCGIS_URL
from etl.sources.usace_nid import USACE_NID_CSV_URL
from etl.sources.wikidata_closed import WIKIDATA_SPARQL_ENDPOINT

logger = logging.getLogger("mothball.etl.fetchers")

DEFAULT_USER_AGENT = os.environ.get(
    "MOTHBALL_SEC_USER_AGENT",
    "MothballDataResearch mothball@sawyer.systems",
)

_THREAD_LOCAL = threading.local()


def _get_requests_session() -> Optional["requests.Session"]:
    if requests is None:
        return None
    sess = getattr(_THREAD_LOCAL, "session", None)
    if sess is None:
        sess = requests.Session()
        if HTTPAdapter is not None:
            adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16)
            sess.mount("https://", adapter)
            sess.mount("http://", adapter)
        _THREAD_LOCAL.session = sess
    return sess


def _http_get_bytes(url: str, timeout: int = 60, user_agent: str = DEFAULT_USER_AGENT, retries: int = 3) -> bytes:
    last_err: Optional[Exception] = None
    sess = _get_requests_session()
    headers = {"User-Agent": user_agent, "Accept-Encoding": "gzip, deflate"}
    for attempt in range(retries):
        try:
            if sess is not None:
                resp = sess.get(url, headers=headers, timeout=timeout)
                if resp.status_code in (429, 500, 502, 503, 504) and attempt + 1 < retries:
                    retry_after = resp.headers.get("Retry-After")
                    delay = float(retry_after) if retry_after and retry_after.isdigit() else 1.5 * (attempt + 1)
                    time.sleep(min(delay, 15.0))
                    continue
                resp.raise_for_status()
                return resp.content
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding", "").lower() == "gzip":
                    return gzip.decompress(raw)
                return raw
        except urllib.error.HTTPError as e:
            last_err = e
            if e.code in (429, 500, 502, 503, 504) and attempt + 1 < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
        except Exception as e:
            last_err = e
            if attempt + 1 < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
    assert last_err is not None
    raise last_err


def _http_get_json(url: str, timeout: int = 60, user_agent: str = DEFAULT_USER_AGENT) -> dict:
    raw = _http_get_bytes(url, timeout=timeout, user_agent=user_agent)
    return json.loads(raw.decode("utf-8", "replace"))


def _effective_limit(max_records: Optional[int]) -> Optional[int]:
    if max_records is None or max_records <= 0:
        return None
    return max_records


def _fetch_arcgis_paginated_geojson(
    endpoint: str,
    where: str,
    out_fields: str,
    page_size: int = 1000,
    max_records: Optional[int] = None,
) -> dict:
    """Paginate an ArcGIS MapServer/FeatureServer GeoJSON query using resultOffset."""
    limit = _effective_limit(max_records)
    all_features: list[dict] = []
    offset = 0
    while limit is None or len(all_features) < limit:
        remaining = page_size if limit is None else min(page_size, limit - len(all_features))
        qs = urllib.parse.urlencode(
            {
                "where": where,
                "outFields": out_fields,
                "f": "geojson",
                "resultOffset": str(offset),
                "resultRecordCount": str(remaining),
            }
        )
        data = _http_get_json(f"{endpoint}?{qs}")
        feats = data.get("features") or []
        if not feats:
            break
        all_features.extend(feats)
        if len(feats) < remaining:
            break
        offset += len(feats)
        time.sleep(0.15)
    return {"type": "FeatureCollection", "features": all_features}


def _fetch_arcgis_paginated_point_attrs(
    endpoint: str,
    where: str,
    out_fields: str,
    page_size: int = 2000,
    max_records: Optional[int] = None,
    lat_field: str = "LATITUDE",
    lon_field: str = "LONGITUDE",
) -> dict:
    """Paginate an ArcGIS FeatureServer/MapServer query with returnGeometry=false for fast fetches."""
    limit = _effective_limit(max_records)
    all_features: list[dict] = []
    offset = 0
    while limit is None or len(all_features) < limit:
        remaining = page_size if limit is None else min(page_size, limit - len(all_features))
        qs = urllib.parse.urlencode(
            {
                "where": where,
                "outFields": out_fields,
                "returnGeometry": "false",
                "f": "json",
                "resultOffset": str(offset),
                "resultRecordCount": str(remaining),
            }
        )
        data = _http_get_json(f"{endpoint}?{qs}")
        raw_feats = data.get("features") or []
        if not raw_feats:
            break
        for item in raw_feats:
            attrs = item.get("attributes") or {}
            lat = attrs.get(lat_field)
            lon = attrs.get(lon_field)
            geom = (
                {"type": "Point", "coordinates": [lon, lat]}
                if lat is not None and lon is not None
                else None
            )
            all_features.append({"type": "Feature", "geometry": geom, "properties": attrs})
        if len(raw_feats) < remaining and not data.get("exceededTransferLimit"):
            break
        offset += len(raw_feats)
        time.sleep(0.05)
    return {"type": "FeatureCollection", "features": all_features}


def fetch_fema_structures(
    work_dir: Path, states: Optional[list[str]] = None, max_records: Optional[int] = None
) -> Optional[Path]:
    """Fetch large industrial structural anchors (>= 100k sqft) across target states concurrently."""
    limit = _effective_limit(max_records)
    target_states = states or sorted(ABBR_TO_STATE_FIPS.keys())
    per_state = max(100, limit // max(1, len(target_states))) if limit is not None else None

    def _fetch_one_state(st: str) -> tuple[str, list[dict]]:
        st_fips = ABBR_TO_STATE_FIPS.get(st.upper())
        if not st_fips:
            return st, []
        where = f"FIPS LIKE '{st_fips}%' AND SQFEET >= 100000 AND OCC_CLS = 'Industrial'"
        try:
            fc = _fetch_arcgis_paginated_point_attrs(
                FEMA_ARCGIS_ENDPOINT,
                where=where,
                out_fields="BUILD_ID,OCC_CLS,PRIM_OCC,SQFEET,PROP_ADDR,PROP_ST,FIPS,LATITUDE,LONGITUDE",
                page_size=2000,
                max_records=per_state,
            )
            return st, fc.get("features", [])
        except Exception as e:
            logger.warning("FEMA fetch failed for state %s: %s", st, e)
            return st, []

    by_state: dict[str, list[dict]] = {}
    with ThreadPoolExecutor(max_workers=min(6, max(1, len(target_states)))) as pool:
        for st, feats in pool.map(_fetch_one_state, target_states):
            by_state[st] = feats

    features: list[dict] = []
    for st in target_states:
        features.extend(by_state.get(st, []))

    out = work_dir / "fema" / "live_fema_structures.geojson"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"type": "FeatureCollection", "features": features}), encoding="utf-8")
    logger.info("Fetched %d FEMA USA Structures -> %s", len(features), out)
    return out


def fetch_usace_fuds(
    work_dir: Path, states: Optional[list[str]] = None, max_records: Optional[int] = None
) -> Optional[Path]:
    if states:
        quoted = ",".join(f"'{s.upper()}'" for s in states)
        where = f"STATE IN ({quoted})"
    else:
        where = "1=1"
    fc = _fetch_arcgis_paginated_geojson(
        USACE_FUDS_ARCGIS_URL,
        where=where,
        out_fields="*",
        page_size=1000,
        max_records=max_records,
    )
    out = work_dir / "usace_fuds" / "live_usace_fuds.geojson"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(fc), encoding="utf-8")
    logger.info("Fetched %d USACE FUDS sites -> %s", len(fc["features"]), out)
    return out


def fetch_epa_brownfields(
    work_dir: Path, states: Optional[list[str]] = None, max_records: Optional[int] = None
) -> Optional[Path]:
    base_where = "PGM_SYS_ACRNM IN ('ACRES','SEMS')"
    if states:
        quoted = ",".join(f"'{s.upper()}'" for s in states)
        where = f"{base_where} AND STATE_CODE IN ({quoted})"
    else:
        where = base_where
    fc = _fetch_arcgis_paginated_point_attrs(
        EPA_BROWNFIELDS_ARCGIS_URL,
        where=where,
        out_fields="REGISTRY_ID,PRIMARY_NAME,LOCATION_ADDRESS,STATE_CODE,FIPS_CODE,PGM_SYS_ACRNM,LATITUDE83,LONGITUDE83",
        page_size=2000,
        max_records=max_records,
        lat_field="LATITUDE83",
        lon_field="LONGITUDE83",
    )
    out = work_dir / "epa_brownfields" / "live_epa_brownfields.geojson"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(fc), encoding="utf-8")
    logger.info("Fetched %d EPA Brownfields/Superfund sites -> %s", len(fc["features"]), out)
    return out


def fetch_stb_rail(
    work_dir: Path, states: Optional[list[str]] = None, max_records: Optional[int] = None
) -> Optional[Path]:
    base_where = "NET IN ('A','X')"
    if states:
        quoted = ",".join(f"'{s.upper()}'" for s in states)
        where = f"{base_where} AND STATEAB IN ({quoted})"
    else:
        where = base_where
    fc = _fetch_arcgis_paginated_geojson(
        BTS_ABANDONED_RAIL_ENDPOINT,
        where=where,
        out_fields="OBJECTID,FRAARCID,STFIPS,CNTYFIPS,STCNTYFIPS,STATEAB,RROWNER1,SUBDIV,NET",
        page_size=1000,
        max_records=max_records,
    )
    out = work_dir / "stb_rail" / "live_stb_rail.geojson"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(fc), encoding="utf-8")
    logger.info("Fetched %d FRA/STB abandoned rail corridors -> %s", len(fc["features"]), out)
    return out


def fetch_nces_ccd(
    work_dir: Path, states: Optional[list[str]] = None, max_records: Optional[int] = None
) -> Optional[Path]:
    limit = _effective_limit(max_records)
    target_states = states or sorted(ABBR_TO_STATE_FIPS.keys())

    def _fetch_one_state(st: str) -> tuple[str, list[dict]]:
        st_fips = ABBR_TO_STATE_FIPS.get(st.upper())
        if not st_fips:
            return st, []
        fips_int = int(st_fips)
        url = f"https://educationdata.urban.org/api/v1/schools/ccd/directory/2022/?fips={fips_int}&school_status=2"
        state_rows: list[dict] = []
        try:
            while url and (limit is None or len(state_rows) < limit):
                page = _http_get_json(url, timeout=30)
                rows = page.get("results") or []
                state_rows.extend(rows)
                url = page.get("next")
                time.sleep(0.05)
        except Exception as e:
            logger.warning("NCES CCD fetch failed for state %s: %s", st, e)
        return st, state_rows

    by_state: dict[str, list[dict]] = {}
    with ThreadPoolExecutor(max_workers=min(6, max(1, len(target_states)))) as pool:
        for st, rows in pool.map(_fetch_one_state, target_states):
            by_state[st] = rows

    results: list[dict] = []
    for st in target_states:
        results.extend(by_state.get(st, []))
    if limit is not None:
        results = results[:limit]

    out = work_dir / "nces_ccd" / "live_nces_ccd.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"results": results}), encoding="utf-8")
    logger.info("Fetched %d NCES CCD closed schools -> %s", len(results), out)
    return out


def fetch_cms_pos(work_dir: Path) -> Optional[Path]:
    """Discover and download the latest CMS Provider of Services CSV via data.cms.gov/data.json."""
    cat = _http_get_json("https://data.cms.gov/data.json", timeout=30)
    candidates: list[tuple[str, str]] = []
    for ds in cat.get("dataset", []):
        title = str(ds.get("title") or "")
        if "provider of services" not in title.lower():
            continue
        for dist in ds.get("distribution", []):
            dl = str(dist.get("downloadURL") or "")
            if dl.lower().endswith(".csv"):
                candidates.append((str(ds.get("modified") or title), dl))
    if not candidates:
        raise RuntimeError("No CMS Provider of Services CSV found in data.cms.gov/data.json")
    candidates.sort(key=lambda x: x[0], reverse=True)
    csv_url = candidates[0][1]
    raw = _http_get_bytes(csv_url, timeout=90)
    out = work_dir / "cms_pos" / "live_cms_pos.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(raw)
    logger.info("Downloaded CMS POS CSV (%d bytes) from %s", len(raw), csv_url)
    return out


def fetch_eia_860(work_dir: Path) -> Optional[Path]:
    """Discover the latest annual EIA Form 860 ZIP and extract retired generators to CSV."""
    try:
        import openpyxl  # type: ignore
    except ImportError as e:
        raise RuntimeError("openpyxl is required for live EIA Form 860 XLSX extraction") from e

    index_html = _http_get_bytes("https://www.eia.gov/electricity/data/eia860/", timeout=30).decode(
        "utf-8", "replace"
    )
    matches = re.findall(r'href="([^"]*eia860\d{4}\.zip)"', index_html, flags=re.IGNORECASE)
    if not matches:
        raise RuntimeError("Could not locate eia860YYYY.zip link on EIA Form 860 page")
    zip_rel = sorted(set(matches), reverse=True)[0]
    zip_url = urllib.parse.urljoin("https://www.eia.gov/electricity/data/eia860/", zip_rel)
    raw_zip = _http_get_bytes(zip_url, timeout=90)

    plants: dict[str, dict] = {}
    retired_rows: list[dict] = []

    with zipfile.ZipFile(io.BytesIO(raw_zip)) as zf:
        plant_file = next((n for n in zf.namelist() if "2___Plant" in n and n.endswith(".xlsx")), None)
        gen_file = next((n for n in zf.namelist() if "3_1_Generator" in n and n.endswith(".xlsx")), None)
        if not plant_file or not gen_file:
            raise RuntimeError(f"Expected Plant/Generator XLSX sheets missing in {zip_url}")

        with zf.open(plant_file) as pf:
            wb = openpyxl.load_workbook(io.BytesIO(pf.read()), read_only=True, data_only=True)
            ws = wb.active
            rows_iter = ws.iter_rows(values_only=True)
            header = []
            for row in rows_iter:
                if row and any(str(c or "").strip() == "Plant Code" for c in row):
                    header = [str(c or "").strip() for c in row]
                    break
            for row in rows_iter:
                if not row:
                    continue
                rec = dict(zip(header, row))
                pcode = str(rec.get("Plant Code") or "").strip()
                if pcode:
                    plants[pcode] = rec

        with zf.open(gen_file) as gf:
            wb = openpyxl.load_workbook(io.BytesIO(gf.read()), read_only=True, data_only=True)
            sheet_name = next((s for s in wb.sheetnames if "retired" in s.lower()), wb.sheetnames[-1])
            ws = wb[sheet_name]
            rows_iter = ws.iter_rows(values_only=True)
            header = []
            for row in rows_iter:
                if row and any(str(c or "").strip() == "Plant Code" for c in row):
                    header = [str(c or "").strip() for c in row]
                    break
            for row in rows_iter:
                if not row:
                    continue
                rec = dict(zip(header, row))
                pcode = str(rec.get("Plant Code") or "").strip()
                pinfo = plants.get(pcode)
                if not pinfo:
                    continue
                retired_rows.append(
                    {
                        "Plant Code": pcode,
                        "Plant Name": pinfo.get("Plant Name", ""),
                        "Street Address": pinfo.get("Street Address", ""),
                        "State": pinfo.get("State", ""),
                        "County": pinfo.get("County", ""),
                        "County Code": "",
                        "County FIPS": "",
                        "Latitude": pinfo.get("Latitude", ""),
                        "Longitude": pinfo.get("Longitude", ""),
                        "Generator ID": rec.get("Generator ID", "1"),
                        "Status": rec.get("Status", "RE") or "RE",
                        "Retirement Year": rec.get("Retirement Year", ""),
                        "Energy Source 1": rec.get("Energy Source 1", ""),
                        "Nameplate Capacity (MW)": rec.get("Nameplate Capacity (MW)", ""),
                    }
                )

    out = work_dir / "eia_860" / "live_eia860_retired.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "Plant Code", "Plant Name", "Street Address", "State", "County", "County Code", "County FIPS",
        "Latitude", "Longitude", "Generator ID", "Status", "Retirement Year",
        "Energy Source 1", "Nameplate Capacity (MW)",
    ]
    with out.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(retired_rows)
    logger.info("Extracted %d retired EIA 860 generators -> %s", len(retired_rows), out)
    return out


def fetch_sec_abs_ee(work_dir: Path, max_filings: int = 5) -> list[Path]:
    """Search recent SEC EDGAR Form ABS-EE filings via EFTS and download EX-102 XML exhibits."""
    search_url = "https://efts.sec.gov/LATEST/search-index?forms=ABS-EE"
    data = _http_get_json(search_url, timeout=30)
    hits = (data.get("hits") or {}).get("hits") or []
    out_dir = work_dir / "sec_abs_ee"
    out_dir.mkdir(parents=True, exist_ok=True)
    saved: list[Path] = []

    for hit in hits[: max_filings * 3]:
        if len(saved) >= max_filings:
            break
        src = hit.get("_source") or {}
        ciks = src.get("ciks") or []
        adsh = str(src.get("adsh") or "").strip()
        if not ciks or not adsh:
            continue
        cik_num = str(int(ciks[0]))
        adsh_nodash = adsh.replace("-", "")
        idx_url = f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{adsh_nodash}/index.json"
        try:
            time.sleep(0.2)
            idx = _http_get_json(idx_url, timeout=25)
            items = (idx.get("directory") or {}).get("item") or []
            xml_item = next(
                (
                    it["name"]
                    for it in items
                    if str(it.get("name", "")).lower().endswith(".xml")
                    and ("102" in str(it.get("name", "")).lower() or "asset" in str(it.get("name", "")).lower())
                ),
                None,
            )
            if not xml_item:
                continue
            time.sleep(0.2)
            xml_bytes = _http_get_bytes(
                f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{adsh_nodash}/{xml_item}",
                timeout=45,
            )
            dst = out_dir / f"{adsh_nodash}_{xml_item}"
            dst.write_bytes(xml_bytes)
            saved.append(dst)
        except Exception as e:
            logger.warning("Skipping SEC ABS-EE %s: %s", adsh, e)

    logger.info("Downloaded %d SEC Form ABS-EE EX-102 XML filings -> %s", len(saved), out_dir)
    return saved


def fetch_cinema_treasures(
    work_dir: Path,
    states: Optional[list[str]] = None,
    max_records: Optional[int] = None,
    max_pages_per_state: int = 15,
) -> Optional[Path]:
    """Fetch standing closed theaters from Cinema Treasures by subtracting demolished IDs per state."""
    limit = _effective_limit(max_records)
    target_states = [s.upper() for s in (states or sorted(ABBR_TO_STATE_SLUG.keys())) if s.upper() in ABBR_TO_STATE_SLUG]

    def _scrape_status(state_slug: str, status: str) -> list[dict]:
        collected: list[dict] = []
        seen_ids: set[str] = set()
        for page in range(1, max_pages_per_state + 1):
            qs = f"status={status}" if page == 1 else f"status={status}&page={page}"
            url = f"https://cinematreasures.org/theaters/united-states/{state_slug}?{qs}"
            try:
                raw_html = _http_get_bytes(url, timeout=30).decode("utf-8", "replace")
            except Exception as e:
                logger.warning("Cinema Treasures fetch failed for %s (%s p.%d): %s", state_slug, status, page, e)
                break
            rows = parse_cinema_treasures_html(raw_html)
            if not rows:
                break
            new_count = 0
            for r in rows:
                if r["theater_id"] not in seen_ids:
                    seen_ids.add(r["theater_id"])
                    collected.append(r)
                    new_count += 1
            if new_count == 0 or f"page={page + 1}" not in raw_html:
                break
            time.sleep(0.2)
        return collected

    features: list[dict] = []
    for st in target_states:
        if limit is not None and len(features) >= limit:
            break
        slug = ABBR_TO_STATE_SLUG[st]
        closed_rows = _scrape_status(slug, "closed")
        demo_rows = _scrape_status(slug, "demolished")
        demo_ids = {r["theater_id"] for r in demo_rows}
        for r in closed_rows:
            if r["theater_id"] in demo_ids:
                continue
            r["state_abbr"] = r.get("state_abbr") or st
            features.append(
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [r["lon"], r["lat"]]},
                    "properties": r,
                }
            )
            if limit is not None and len(features) >= limit:
                break

    out = work_dir / "cinema_treasures" / "live_cinema_treasures.geojson"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"type": "FeatureCollection", "features": features}), encoding="utf-8")
    logger.info("Fetched %d standing closed Cinema Treasures theaters -> %s", len(features), out)
    return out


def _run_wikidata_sparql(sparql: str) -> list[dict]:
    qs = urllib.parse.urlencode({"query": sparql, "format": "json"})
    url = f"{WIKIDATA_SPARQL_ENDPOINT}?{qs}"
    raw = _http_get_bytes(url, timeout=60)
    data = json.loads(raw.decode("utf-8", "replace"))
    return (data.get("results") or {}).get("bindings") or []


def fetch_wikidata_closed(
    work_dir: Path,
    states: Optional[list[str]] = None,
    max_records: Optional[int] = None,
) -> Optional[Path]:
    """Fetch US venues with P3999 closure dates plus ghost towns & closed institutions/attractions."""
    limit = _effective_limit(max_records) or 5000
    sparql_venues = f"""
SELECT DISTINCT ?item ?itemLabel ?coord ?closed ?state ?stateLabel ?instanceLabel WHERE {{
  ?item wdt:P17 wd:Q30 ;
        wdt:P625 ?coord ;
        wdt:P3999 ?closed .
  OPTIONAL {{ ?item wdt:P5816 ?state . }}
  OPTIONAL {{ ?item wdt:P31 ?instance . }}
  FILTER(!BOUND(?state) || (?state != wd:Q56556915 && ?state != wd:Q19860854))
  SERVICE wikibase:label {{ bd:serviceParam wikibase:language "en". }}
}}
LIMIT {limit}
"""
    sparql_ghosts = f"""
SELECT DISTINCT ?item ?itemLabel ?coord ?closed ?state ?stateLabel ?instanceLabel WHERE {{
  {{
    ?item wdt:P17 wd:Q30 ;
          wdt:P625 ?coord ;
          wdt:P31/wdt:P279* wd:Q74047 .
    OPTIONAL {{ ?item wdt:P576 ?closed . }}
  }} UNION {{
    ?item wdt:P17 wd:Q30 ;
          wdt:P625 ?coord ;
          wdt:P3999 ?closed .
    ?item wdt:P31/wdt:P279* ?cls .
    VALUES ?cls {{ wd:Q130003 wd:Q194195 wd:Q40357 wd:Q1774898 }}
  }}
  OPTIONAL {{ ?item wdt:P5816 ?state . }}
  OPTIONAL {{ ?item wdt:P31 ?instance . }}
  FILTER(!BOUND(?state) || (?state != wd:Q56556915 && ?state != wd:Q19860854))
  SERVICE wikibase:label {{ bd:serviceParam wikibase:language "en". }}
}}
LIMIT {limit}
"""
    bindings = _run_wikidata_sparql(sparql_venues)
    try:
        bindings.extend(_run_wikidata_sparql(sparql_ghosts))
    except Exception as e:
        logger.warning("Wikidata ghost town / closed institution SPARQL query failed: %s", e)

    # Deduplicate multi-P31 rows per item URI, preferring 'ghost town' instanceLabel when present.
    deduped: dict[str, dict] = {}
    for row in bindings:
        uri = (row.get("item") or {}).get("value") or ""
        if not uri:
            continue
        inst_l = ((row.get("instanceLabel") or {}).get("value") or "").lower()
        prev = deduped.get(uri)
        if prev is None:
            deduped[uri] = row
        else:
            prev_inst_l = ((prev.get("instanceLabel") or {}).get("value") or "").lower()
            if "ghost town" in inst_l and "ghost town" not in prev_inst_l:
                deduped[uri] = row

    merged = list(deduped.values())
    out = work_dir / "wikidata_closed" / "live_wikidata_closed.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"results": {"bindings": merged}}), encoding="utf-8")
    logger.info("Fetched %d deduplicated Wikidata closed US venues & ghost towns -> %s", len(merged), out)
    return out


def fetch_gnis_historical(
    work_dir: Path,
    states: Optional[list[str]] = None,
    max_records: Optional[int] = None,
) -> Optional[Path]:
    """Download USGS GNIS HistoricalFeatures_National_Text.zip."""
    raw = _http_get_bytes(GNIS_HISTORICAL_ZIP_URL, timeout=90)
    out = work_dir / "gnis_historical" / "HistoricalFeatures_National_Text.zip"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(raw)
    logger.info("Fetched USGS GNIS Historical Features (%d bytes) -> %s", len(raw), out)
    return out


def fetch_msha_mines(
    work_dir: Path,
    states: Optional[list[str]] = None,
    max_records: Optional[int] = None,
) -> Optional[Path]:
    """Download DOL/MSHA Mines.zip bulk dataset."""
    raw = _http_get_bytes(MSHA_MINES_ZIP_URL, timeout=90)
    out = work_dir / "msha_mines" / "Mines.zip"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(raw)
    logger.info("Fetched MSHA Mines.zip (%d bytes) -> %s", len(raw), out)
    return out


def fetch_hifld_prisons(
    work_dir: Path,
    states: Optional[list[str]] = None,
    max_records: Optional[int] = None,
) -> Optional[Path]:
    """Fetch closed correctional facilities (`STATUS='CLOSED'`) from HIFLD/FEMA RAPT."""
    where = "STATUS = 'CLOSED'"
    if states:
        quoted = ",".join(f"'{s.upper()}'" for s in states)
        where = f"{where} AND STATE IN ({quoted})"
    fc = _fetch_arcgis_paginated_geojson(
        HIFLD_PRISONS_ENDPOINT,
        where=where,
        out_fields="FACILITYID,NAME,ADDRESS,CITY,STATE,COUNTYFIPS,COUNTY,TYPE,STATUS,SECURELVL,CAPACITY,SOURCEDATE",
        page_size=1000,
        max_records=max_records,
    )
    out = work_dir / "hifld_prisons" / "live_hifld_closed_prisons.geojson"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(fc), encoding="utf-8")
    logger.info("Fetched %d HIFLD closed correctional facilities -> %s", len(fc["features"]), out)
    return out


def fetch_usace_nid(
    work_dir: Path,
    states: Optional[list[str]] = None,
    max_records: Optional[int] = None,
) -> Optional[Path]:
    """Download USACE National Inventory of Dams CSV."""
    raw = _http_get_bytes(USACE_NID_CSV_URL, timeout=120)
    out = work_dir / "usace_nid" / "nid_nation.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(raw)
    logger.info("Fetched USACE NID CSV (%d bytes) -> %s", len(raw), out)
    return out


def fetch_overture_places_closed(
    work_dir: Path,
    states: Optional[list[str]] = None,
    max_records: Optional[int] = None,
) -> Optional[Path]:
    """Discover latest Overture Maps release via STAC and extract closed US POIs using DuckDB (optional)."""
    try:
        import duckdb  # type: ignore
    except ImportError:
        logger.info(
            "Skipping live Overture S3 Parquet fetch (optional 'duckdb' package not installed); "
            "place pre-exported Overture/FSQ GeoJSON/JSONL/CSV files in %s/overture_fsq_closed/ to ingest.",
            work_dir,
        )
        return None

    catalog = _http_get_json("https://stac.overturemaps.org/catalog.json", timeout=30)
    release_links = [
        lnk.get("title") or lnk.get("href", "")
        for lnk in (catalog.get("links") or [])
        if lnk.get("rel") == "child"
    ]
    releases = sorted(
        (re.search(r"20\d{2}-\d{2}-\d{2}\.\d+", str(r)).group(0) for r in release_links if re.search(r"20\d{2}-\d{2}-\d{2}\.\d+", str(r))),
        reverse=True,
    )
    if not releases:
        raise RuntimeError("Could not discover Overture release version from STAC catalog")
    latest = releases[0]
    s3_glob = f"s3://overturemaps-us-west-2/release/{latest}/theme=places/type=place/*"

    limit = _effective_limit(max_records) or 50000
    state_sql = ""
    if states:
        quoted = ",".join(f"'{s.upper()}'" for s in states)
        state_sql = f"AND addresses[1].region IN ({quoted})"

    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial; INSTALL httpfs; LOAD httpfs; SET s3_region='us-west-2';")
    rows = con.execute(
        f"""
        SELECT
            id,
            names.primary AS name,
            categories.primary AS primary_category,
            operating_status,
            addresses[1].freeform AS address,
            addresses[1].locality AS locality,
            addresses[1].region AS region,
            addresses[1].postcode AS postcode,
            ST_Y(geometry) AS lat,
            ST_X(geometry) AS lon
        FROM read_parquet('{s3_glob}', filename=false, hive_partitioning=1)
        WHERE addresses[1].country = 'US'
          AND operating_status IN ('permanently_closed', 'open')
          {state_sql}
        LIMIT {limit}
        """
    ).fetchall()
    cols = ["id", "name", "primary_category", "operating_status", "address", "locality", "region", "postcode", "lat", "lon"]

    out = work_dir / "overture_fsq_closed" / f"overture_{latest}.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(dict(zip(cols, row))) + "\n")
    logger.info("Fetched %d Overture Places rows (%s) -> %s", len(rows), latest, out)
    return out


def fetch_all_live_sources(
    work_dir: Path,
    states: Optional[list[str]] = None,
    max_per_source: Optional[int] = None,
    only_sources: Optional[Iterable[str]] = None,
) -> dict[str, str]:
    """Run live downloaders for all requested Tier 1 federal sources; returns per-source status."""
    selected = (
        {s.strip().lower() for s in only_sources if s.strip()}
        if only_sources
        else {
            "fema",
            "usace_fuds",
            "epa_brownfields",
            "stb_rail",
            "nces_ccd",
            "cms_pos",
            "eia_860",
            "sec_abs_ee",
            "cinema_treasures",
            "wikidata_closed",
            "gnis_historical",
            "msha_mines",
            "hifld_prisons",
            "usace_nid",
        }
    )
    results: dict[str, str] = {}

    jobs = [
        ("fema", lambda: fetch_fema_structures(work_dir, states=states, max_records=max_per_source)),
        ("usace_fuds", lambda: fetch_usace_fuds(work_dir, states=states, max_records=max_per_source)),
        ("epa_brownfields", lambda: fetch_epa_brownfields(work_dir, states=states, max_records=max_per_source)),
        ("stb_rail", lambda: fetch_stb_rail(work_dir, states=states, max_records=max_per_source)),
        ("nces_ccd", lambda: fetch_nces_ccd(work_dir, states=states, max_records=max_per_source)),
        ("cms_pos", lambda: fetch_cms_pos(work_dir)),
        ("eia_860", lambda: fetch_eia_860(work_dir)),
        ("sec_abs_ee", lambda: fetch_sec_abs_ee(work_dir, max_filings=25)),
        ("cinema_treasures", lambda: fetch_cinema_treasures(work_dir, states=states, max_records=max_per_source)),
        ("wikidata_closed", lambda: fetch_wikidata_closed(work_dir, states=states, max_records=max_per_source)),
        ("gnis_historical", lambda: fetch_gnis_historical(work_dir, states=states, max_records=max_per_source)),
        ("msha_mines", lambda: fetch_msha_mines(work_dir, states=states, max_records=max_per_source)),
        ("hifld_prisons", lambda: fetch_hifld_prisons(work_dir, states=states, max_records=max_per_source)),
        ("usace_nid", lambda: fetch_usace_nid(work_dir, states=states, max_records=max_per_source)),
        ("overture_fsq_closed", lambda: fetch_overture_places_closed(work_dir, states=states, max_records=max_per_source)),
    ]

    active_jobs = [(name, fn) for name, fn in jobs if name in selected]
    if not active_jobs:
        return results

    with ThreadPoolExecutor(max_workers=len(active_jobs)) as pool:
        future_map = {pool.submit(fn): name for name, fn in active_jobs}
        for fut in as_completed(future_map):
            name = future_map[fut]
            try:
                fut.result()
                results[name] = "ok"
            except Exception as e:
                logger.error("Live fetch failed for %s: %s", name, e)
                results[name] = f"error: {e}"

    return results

"""CMS Provider of Services ETL — Terminated Hospitals & Medical Facilities."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Optional

from etl.counties import normalize_county_fips, valid_coords
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

CMS_POS_CATALOG_URL = "https://data.cms.gov/provider-characteristics/hospitals-and-other-facilities/provider-of-services-file-hospital-non-hospital-facilities"

# Termination codes in CMS POS where '00' = active provider; all others are terminated/closed
ACTIVE_TERM_CODES = {"00", "0", ""}


def _to_float(val: object) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _format_cms_date(raw: str) -> str:
    digits = "".join(ch for ch in raw if ch.isdigit())
    if len(digits) == 8:
        return f"{digits[0:4]}-{digits[4:6]}-{digits[6:8]}"
    return "2020-01-01"


def ingest_cms_pos_csv(path: Path) -> NormalizedBatch:
    """Ingest CMS Provider of Services CSV filtered for terminated facilities (case-insensitive headers)."""
    batch = NormalizedBatch()
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for raw_row in reader:
            row = {str(k).strip().upper(): v for k, v in raw_row.items() if k is not None}
            term_cd = str(row.get("PGM_TRMNTN_CD") or "").strip()
            if term_cd in ACTIVE_TERM_CODES:
                continue

            norm = normalize_county_fips(
                row.get("COUNTY_FIPS") or row.get("FIPS"),
                row.get("STATE_CD"),
                row.get("FIPS_CNTY_CD"),
            )
            if not norm:
                continue
            state_abbr, county_fips = norm

            lat = _to_float(row.get("LATITUDE") or row.get("LAT"))
            lon = _to_float(row.get("LONGITUDE") or row.get("LON"))
            if not valid_coords(lat, lon):
                continue

            prvdr_num = str(row.get("PRVDR_NUM") or "").strip()
            if not prvdr_num:
                continue
            anchor_key = f"cms:{prvdr_num}"
            name = str(row.get("FAC_NAME") or f"Terminated Medical Facility {prvdr_num}").strip()
            street = str(row.get("ST_ADR") or "").strip()
            city = str(row.get("CITY_NAME") or "").strip()
            address = f"{street}, {city}, {state_abbr}".strip(", ")
            term_dt = _format_cms_date(str(row.get("TRMNTN_EXPRTN_DT") or ""))
            cat_cd = str(row.get("PRVDR_CTGRY_CD") or "").strip()

            batch.structures.append(
                StructureRecord(
                    anchor_key=anchor_key,
                    county_fips=county_fips,
                    state_abbr=state_abbr,
                    name=name,
                    address=address,
                    lat=lat,
                    lon=lon,
                    occupancy_class=f"CMS Category {cat_cd}",
                    category="medical",
                    source_anchor="cms_pos",
                )
            )
            batch.signals.append(
                SignalRecord(
                    signal_key=f"cms:{prvdr_num}:term",
                    anchor_key=anchor_key,
                    source_id="cms_pos",
                    signal_type="regulatory_death_certificate",
                    weight=50,
                    summary=f"CMS Provider of Services termination (code {term_cd}, effective {term_dt})",
                    observed_at=term_dt,
                    raw_metadata=json.dumps(
                        {"prvdr_num": prvdr_num, "pgm_trmntn_cd": term_cd, "category_code": cat_cd}
                    ),
                )
            )
    return batch

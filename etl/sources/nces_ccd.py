"""NCES Common Core of Data (CCD) ETL — Closed Public & Vocational Schools."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Optional

from etl.counties import normalize_county_fips, valid_coords
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

NCES_CCD_URL = "https://nces.ed.gov/ccd/files.asp"

# NCES SY_STATUS codes: 2 = Closed, 6 = Inactive
CLOSED_SY_STATUSES = {"2", "6", "CLOSED", "INACTIVE"}


def _to_float(val: object) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def ingest_nces_ccd(path: Path) -> NormalizedBatch:
    """Ingest NCES CCD closed schools from either raw CSV or Urban Institute JSON API dump."""
    if path.suffix.lower() == ".json":
        return ingest_nces_ccd_json(path)
    return ingest_nces_ccd_csv(path)


def ingest_nces_ccd_json(path: Path) -> NormalizedBatch:
    """Ingest closed schools from Urban Institute Education Data Portal JSON (`school_status` in {2, 6})."""
    batch = NormalizedBatch()
    data = json.loads(path.read_text(encoding="utf-8"))
    rows = data.get("results", data) if isinstance(data, dict) else data
    if not isinstance(rows, list):
        return batch

    for row in rows:
        status_val = str(row.get("school_status") or "").strip().upper()
        if status_val not in CLOSED_SY_STATUSES:
            continue
        norm = normalize_county_fips(row.get("county_code"), None, None)
        if not norm:
            continue
        state_abbr, county_fips = norm
        lat = _to_float(row.get("latitude"))
        lon = _to_float(row.get("longitude"))
        if not valid_coords(lat, lon):
            continue
        ncessch = str(row.get("ncessch") or "").strip()
        if not ncessch:
            continue
        name = str(row.get("school_name") or f"Closed School {ncessch}").strip()
        street = str(row.get("street_location") or row.get("street_mailing") or "").strip()
        city = str(row.get("city_location") or row.get("city_mailing") or "").strip()
        address = ", ".join(p for p in (street, city, state_abbr) if p)
        year = str(row.get("year") or "2022")[:4]
        anchor_key = f"nces:{ncessch}"

        batch.structures.append(
            StructureRecord(
                anchor_key=anchor_key,
                county_fips=county_fips,
                state_abbr=state_abbr,
                name=name,
                address=address,
                lat=lat,
                lon=lon,
                occupancy_class="Public/Vocational School",
                category="industrial",
                source_anchor="nces_ccd",
            )
        )
        batch.signals.append(
            SignalRecord(
                signal_key=f"nces:{ncessch}:closed",
                anchor_key=anchor_key,
                source_id="nces_ccd",
                signal_type="regulatory_death_certificate",
                weight=50,
                summary=f"NCES Common Core of Data closed school (status={status_val}, year={year})",
                observed_at=f"{year}-06-30",
                raw_metadata=json.dumps({"ncessch": ncessch, "school_status": status_val, "year": year}),
            )
        )
    return batch


def ingest_nces_ccd_csv(path: Path) -> NormalizedBatch:
    """Ingest NCES Common Core of Data directory CSV filtered for closed schools."""
    batch = NormalizedBatch()
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            sy_status = str(row.get("SY_STATUS") or row.get("SY_STATUS_TEXT") or "").strip().upper()
            if sy_status not in CLOSED_SY_STATUSES:
                continue

            norm = normalize_county_fips(
                row.get("CONUM") or row.get("COUNTY_FIPS") or row.get("FIPS"),
                row.get("LSTATE") or row.get("STATENAME"),
                None,
            )
            if not norm:
                continue
            state_abbr, county_fips = norm

            lat = _to_float(row.get("LATCOD") or row.get("LATITUDE") or row.get("LAT"))
            lon = _to_float(row.get("LONCOD") or row.get("LONGITUDE") or row.get("LON"))
            if not valid_coords(lat, lon):
                continue

            ncessch = str(row.get("NCESSCH") or "").strip()
            if not ncessch:
                continue
            name = str(row.get("SCH_NAME") or f"Closed School {ncessch}").strip()
            street = str(row.get("LSTREET1") or "").strip()
            city = str(row.get("LCITY") or "").strip()
            address = ", ".join(p for p in (street, city, state_abbr) if p)
            school_year = str(row.get("SURVYEAR") or "2024").strip()[:4]
            observed = f"{school_year}-06-30" if school_year.isdigit() else "2024-06-30"
            anchor_key = f"nces:{ncessch}"

            batch.structures.append(
                StructureRecord(
                    anchor_key=anchor_key,
                    county_fips=county_fips,
                    state_abbr=state_abbr,
                    name=name,
                    address=address,
                    lat=lat,
                    lon=lon,
                    occupancy_class="Public/Vocational School",
                    category="industrial",
                    source_anchor="nces_ccd",
                )
            )
            batch.signals.append(
                SignalRecord(
                    signal_key=f"nces:{ncessch}:closed",
                    anchor_key=anchor_key,
                    source_id="nces_ccd",
                    signal_type="regulatory_death_certificate",
                    weight=50,
                    summary=f"NCES Common Core of Data closed school status ({sy_status}, SY {school_year})",
                    observed_at=observed,
                    raw_metadata=json.dumps({"ncessch": ncessch, "sy_status": sy_status, "survyear": school_year}),
                )
            )
    return batch

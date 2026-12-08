"""HIFLD / FEMA RAPT Closed Correctional Facilities ETL."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Optional

from etl.counties import (
    normalize_county_fips,
    resolve_county_fips_by_coords,
    resolve_county_fips_by_name,
    valid_coords,
)
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

HIFLD_PRISONS_ENDPOINT = (
    "https://services.arcgis.com/XG15cJAlne2vxtgt/arcgis/rest/services/"
    "Prison_Boundaries_RAPT/FeatureServer/1/query"
)


def _to_float(val: object) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _geom_centroid(geom: dict[str, Any]) -> tuple[Optional[float], Optional[float], Optional[str]]:
    gtype = geom.get("type")
    coords = geom.get("coordinates")
    if not coords:
        return None, None, None
    if gtype == "Point" and len(coords) >= 2:
        return _to_float(coords[1]), _to_float(coords[0]), None
    if gtype == "Polygon" and coords and coords[0]:
        ring = coords[0]
        lon = sum(float(p[0]) for p in ring) / len(ring)
        lat = sum(float(p[1]) for p in ring) / len(ring)
        return lat, lon, json.dumps(geom, separators=(",", ":"))
    if gtype == "MultiPolygon" and coords and coords[0] and coords[0][0]:
        ring = coords[0][0]
        lon = sum(float(p[0]) for p in ring) / len(ring)
        lat = sum(float(p[1]) for p in ring) / len(ring)
        return lat, lon, json.dumps(geom, separators=(",", ":"))
    return None, None, None


def _parse_source_date(raw: Any, fallback: str) -> str:
    if isinstance(raw, (int, float)) and raw > 1_000_000_000:
        sec = float(raw) / 1000.0 if raw > 10_000_000_000 else float(raw)
        return datetime.fromtimestamp(sec, tz=timezone.utc).strftime("%Y-%m-%d")
    s = str(raw or "").strip()
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    return fallback


def ingest_hifld_prisons(path: Path) -> NormalizedBatch:
    """Ingest HIFLD Closed Correctional Facilities GeoJSON or CSV (`STATUS == CLOSED`)."""
    batch = NormalizedBatch()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    if path.suffix.lower() == ".csv":
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            rows = list(csv.DictReader(f))
        items = [({"properties": r, "geometry": None}) for r in rows]
    else:
        data = json.loads(path.read_text(encoding="utf-8"))
        items = data.get("features") or []

    for idx, feat in enumerate(items):
        props = feat.get("properties") or {}
        geom = feat.get("geometry") or {}
        status = str(props.get("STATUS") or "").strip().upper()
        if status != "CLOSED":
            continue

        lat = _to_float(props.get("LATITUDE") or props.get("LAT"))
        lon = _to_float(props.get("LONGITUDE") or props.get("LON"))
        poly_json: Optional[str] = None
        if isinstance(geom, dict) and geom:
            g_lat, g_lon, poly_json = _geom_centroid(geom)
            if not valid_coords(lat, lon):
                lat, lon = g_lat, g_lon
        if not valid_coords(lat, lon):
            continue
        assert lat is not None and lon is not None

        state_raw = str(props.get("STATE") or "").strip().upper()
        county_name = str(props.get("COUNTY") or "").strip()
        norm = (
            normalize_county_fips(props.get("COUNTYFIPS") or props.get("FIPS"), state_raw, None)
            or resolve_county_fips_by_name(state_raw, county_name)
            or resolve_county_fips_by_coords(lat, lon, state_raw or None)
        )
        if not norm:
            continue
        state_abbr, county_fips = norm

        fac_id = str(props.get("FACILITYID") or props.get("FID") or f"row_{idx}").strip()
        name = str(props.get("NAME") or f"Closed Correctional Facility {fac_id}").strip()
        street = str(props.get("ADDRESS") or "").strip()
        city = str(props.get("CITY") or "").strip()
        address = ", ".join(p for p in (street, city, state_abbr) if p)
        fac_type = str(props.get("TYPE") or "Correctional").strip()
        secure_lvl = str(props.get("SECURELVL") or "").strip()
        observed = _parse_source_date(props.get("SOURCEDATE"), today)
        anchor_key = f"hifld_prison:{fac_id}"

        batch.structures.append(
            StructureRecord(
                anchor_key=anchor_key,
                county_fips=county_fips,
                state_abbr=state_abbr,
                name=name,
                address=address,
                lat=lat,
                lon=lon,
                occupancy_class=f"Closed {fac_type} Correctional Facility",
                category="industrial",
                source_anchor="hifld_closed_prisons",
                polygon_geojson=poly_json,
            )
        )
        batch.signals.append(
            SignalRecord(
                signal_key=f"hifld_prison:{fac_id}:closed",
                anchor_key=anchor_key,
                source_id="hifld_closed_prisons",
                signal_type="closed_correctional_facility",
                weight=45,
                summary=f"HIFLD Closed Correctional Facility ({fac_type}, ID {fac_id})",
                observed_at=observed,
                raw_metadata=json.dumps(
                    {
                        "facility_id": fac_id,
                        "type": fac_type,
                        "secure_level": secure_lvl,
                    }
                ),
            )
        )

    return batch

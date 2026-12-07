"""USACE FUDS ETL — Formerly Used Defense Sites."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Optional

from etl.counties import normalize_county_fips, resolve_county_fips_by_name, valid_coords
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

USACE_FUDS_ARCGIS_URL = (
    "https://services7.arcgis.com/n1YM8pTrFmm7L4hs/arcgis/rest/services/"
    "fuds/FeatureServer/1/query"
)


def _to_float(val: object) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def ingest_usace_fuds(path: Path) -> NormalizedBatch:
    """Ingest USACE FUDS properties from GeoJSON or CSV."""
    batch = NormalizedBatch()
    rows: list[dict] = []

    if path.suffix.lower() in (".geojson", ".json"):
        data = json.loads(path.read_text(encoding="utf-8"))
        for feat in data.get("features", []):
            props = dict(feat.get("properties") or {})
            geom = feat.get("geometry") or {}
            if geom.get("type") == "Point" and isinstance(geom.get("coordinates"), list):
                props.setdefault("LONGITUDE", geom["coordinates"][0])
                props.setdefault("LATITUDE", geom["coordinates"][1])
            rows.append(props)
    else:
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            rows = list(csv.DictReader(f))

    for row in rows:
        state_val = row.get("STATE") or row.get("STATE_ABBR")
        norm = normalize_county_fips(
            row.get("COUNTY_FIPS") or row.get("FIPS"),
            state_val,
            row.get("COUNTY_CD"),
        ) or resolve_county_fips_by_name(state_val, row.get("COUNTY"))
        if not norm:
            continue
        state_abbr, county_fips = norm

        lat = _to_float(row.get("LATITUDE") or row.get("LAT"))
        lon = _to_float(row.get("LONGITUDE") or row.get("LON"))
        if not valid_coords(lat, lon):
            continue

        prop_num = str(
            row.get("FUDS_PROP_NUM")
            or row.get("PROPERTY_NUMBER")
            or row.get("DODFUDSPROPERTYNUMBER")
            or row.get("PROPERTYNUMBER")
            or row.get("OBJECTID")
            or ""
        ).strip()
        if not prop_num:
            continue
        name = str(
            row.get("PROPERTY_NAME")
            or row.get("PROPERTYNAME")
            or row.get("SITE_NAME")
            or f"FUDS {prop_num}"
        ).strip()
        city = str(row.get("CITY") or row.get("CLOSESTCITY") or "").strip()
        address = f"{city}, {state_abbr}".strip(", ")
        elig = str(row.get("ELIGIBILITY") or row.get("ELIGIBILITYSTATUS") or "Eligible").strip()
        anchor_key = f"usace_fuds:{prop_num}"

        batch.structures.append(
            StructureRecord(
                anchor_key=anchor_key,
                county_fips=county_fips,
                state_abbr=state_abbr,
                name=name,
                address=address,
                lat=lat,
                lon=lon,
                occupancy_class="Formerly Used Defense Site",
                category="military",
                source_anchor="usace_fuds",
            )
        )
        batch.signals.append(
            SignalRecord(
                signal_key=f"usace_fuds:{prop_num}:site",
                anchor_key=anchor_key,
                source_id="usace_fuds",
                signal_type="regulatory_death_certificate",
                weight=50,
                summary=f"USACE Formerly Used Defense Site ({prop_num}, status={elig})",
                observed_at=str(row.get("LAST_UPDATED") or "2024-01-01")[:10],
                raw_metadata=json.dumps({"fuds_prop_num": prop_num, "eligibility": elig}),
            )
        )

    return batch

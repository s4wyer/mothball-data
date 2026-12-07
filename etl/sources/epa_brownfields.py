"""EPA Brownfields (ACRES) & Superfund (SEMS) ETL."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Optional

from etl.counties import normalize_county_fips, valid_coords
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

EPA_BROWNFIELDS_ARCGIS_URL = (
    "https://geodata.epa.gov/arcgis/rest/services/OEI/FRS_INTERESTS/MapServer/0/query"
)


def _to_float(val: object) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def ingest_epa_brownfields(path: Path) -> NormalizedBatch:
    """Ingest EPA Brownfields / Superfund CSV or GeoJSON export."""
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
        norm = normalize_county_fips(
            row.get("COUNTY_FIPS") or row.get("FIPS_CODE") or row.get("FIPS"),
            row.get("STATE_CODE") or row.get("STATE"),
            row.get("COUNTY_CD"),
        )
        if not norm:
            continue
        state_abbr, county_fips = norm

        lat = _to_float(row.get("LATITUDE83") or row.get("LATITUDE") or row.get("LAT"))
        lon = _to_float(row.get("LONGITUDE83") or row.get("LONGITUDE") or row.get("LON"))
        if not valid_coords(lat, lon):
            continue

        site_id = str(row.get("REGISTRY_ID") or row.get("EPA_ID") or row.get("ACRES_PROPERTY_ID") or "").strip()
        if not site_id:
            continue
        program = str(row.get("PGM_SYS_ACRNM") or row.get("PROGRAM") or "ACRES").strip().upper()
        name = str(row.get("PRIMARY_NAME") or row.get("PROPERTY_NAME") or f"EPA {program} {site_id}").strip()
        address = str(row.get("LOCATION_ADDRESS") or row.get("ADDRESS") or "").strip()
        observed = str(row.get("UPDATE_DATE") or "2024-01-01")[:10]
        anchor_key = f"epa:{program.lower()}:{site_id}"

        batch.structures.append(
            StructureRecord(
                anchor_key=anchor_key,
                county_fips=county_fips,
                state_abbr=state_abbr,
                name=name,
                address=address,
                lat=lat,
                lon=lon,
                occupancy_class=f"EPA {program}",
                category="industrial",
                source_anchor="epa_brownfields_superfund",
            )
        )
        batch.signals.append(
            SignalRecord(
                signal_key=f"epa:{site_id}:{program.lower()}",
                anchor_key=anchor_key,
                source_id="epa_brownfields_superfund",
                signal_type="epa_environmental_site",
                weight=35 if program == "SEMS" else 30,
                summary=f"EPA {program} Brownfield/Superfund registry site ({site_id})",
                observed_at=observed,
                raw_metadata=json.dumps({"site_id": site_id, "program": program}),
            )
        )
    return batch

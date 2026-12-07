"""FEMA USA Structures ETL — filtered for non-residential / large footprints."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Iterable, Optional

from etl.counties import normalize_county_fips, valid_coords
from etl.schema import NormalizedBatch, StructureRecord

FEMA_ARCGIS_ENDPOINT = (
    "https://services2.arcgis.com/FiaPA4ga0iQKduv3/arcgis/rest/services/"
    "USA_Structures_View/FeatureServer/0/query"
)

NON_RESIDENTIAL_PREFIXES = ("COM", "IND", "GOV", "EDU", "REL", "AGR", "ASS", "UTL")
MIN_SQFT = 450.0


def _classify_occupancy(occ_cls: str, prim_occ: str) -> Optional[str]:
    code = f"{occ_cls} {prim_occ}".upper().strip()
    if not code:
        return None
    if any(tok in code for tok in ("RESIDENTIAL", "SINGLE FAMILY", "RES1", "RES2")):
        return None
    if any(tok in code for tok in ("HOSP", "MEDIC", "NURS", "PSYCH", "HEALTH")):
        return "medical"
    if any(tok in code for tok in ("MILIT", "DEFENSE", "ARMORY", "BASE")):
        return "military"
    if any(tok in code for tok in ("COMM", "RETAIL", "MALL", "HOTEL", "OFFICE", "COM")):
        return "zombie_commercial"
    if any(tok in code for tok in ("IND", "MANUF", "WAREH", "PLANT", "UTIL", "AGR", "EDU", "GOV")):
        return "industrial"
    if code.startswith(NON_RESIDENTIAL_PREFIXES):
        return "industrial"
    return None


def _parse_float(val: object) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def ingest_fema_geojson(path: Path) -> NormalizedBatch:
    """Ingest FEMA USA Structures GeoJSON FeatureCollection."""
    batch = NormalizedBatch()
    data = json.loads(path.read_text(encoding="utf-8"))
    for feat in data.get("features", []):
        props = feat.get("properties") or {}
        geom = feat.get("geometry") or {}
        sqft = _parse_float(props.get("SQFEET") or props.get("SQ_FEET") or props.get("sqft"))
        if sqft is None or sqft < MIN_SQFT:
            continue
        occ_cls = str(props.get("OCC_CLS") or "")
        prim_occ = str(props.get("PRIM_OCC") or "")
        category = _classify_occupancy(occ_cls, prim_occ)
        if category is None:
            continue

        norm = normalize_county_fips(
            props.get("FIPS") or props.get("COUNTY_FIPS"),
            props.get("PROP_ST") or props.get("STATE"),
            props.get("COUNTY_CD"),
        )
        if not norm:
            continue
        state_abbr, county_fips = norm

        lat = _parse_float(props.get("LATITUDE") or props.get("LAT"))
        lon = _parse_float(props.get("LONGITUDE") or props.get("LON"))
        if not valid_coords(lat, lon):
            coords = geom.get("coordinates")
            gtype = geom.get("type")
            if gtype == "Point" and isinstance(coords, list) and len(coords) >= 2:
                lon, lat = _parse_float(coords[0]), _parse_float(coords[1])
            elif gtype == "Polygon" and coords and coords[0]:
                ring = coords[0]
                lon = sum(p[0] for p in ring) / len(ring)
                lat = sum(p[1] for p in ring) / len(ring)
        if not valid_coords(lat, lon):
            continue

        build_id = str(props.get("BUILD_ID") or props.get("OBJECTID") or f"{lat:.6f}_{lon:.6f}")
        address = str(props.get("PROP_ADDR") or props.get("ADDRESS") or "").strip()
        name = str(props.get("NAME") or address or f"FEMA Structure {build_id}").strip()
        poly_json = json.dumps(geom, separators=(",", ":")) if geom.get("type") in ("Polygon", "MultiPolygon") else None

        batch.structures.append(
            StructureRecord(
                anchor_key=f"fema:{build_id}",
                county_fips=county_fips,
                state_abbr=state_abbr,
                name=name,
                address=address,
                lat=lat,
                lon=lon,
                footprint_sqft=sqft,
                occupancy_class=f"{occ_cls}/{prim_occ}".strip("/"),
                category=category,
                source_anchor="fema_usa_structures",
                polygon_geojson=poly_json,
            )
        )
    return batch


def ingest_fema_csv(path: Path) -> NormalizedBatch:
    """Ingest FEMA USA Structures tabular CSV export."""
    batch = NormalizedBatch()
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            sqft = _parse_float(row.get("SQFEET") or row.get("sqft"))
            if sqft is None or sqft < MIN_SQFT:
                continue
            occ_cls = str(row.get("OCC_CLS") or "")
            prim_occ = str(row.get("PRIM_OCC") or "")
            category = _classify_occupancy(occ_cls, prim_occ)
            if category is None:
                continue
            norm = normalize_county_fips(row.get("FIPS"), row.get("PROP_ST"), row.get("COUNTY_CD"))
            if not norm:
                continue
            state_abbr, county_fips = norm
            lat = _parse_float(row.get("LATITUDE"))
            lon = _parse_float(row.get("LONGITUDE"))
            if not valid_coords(lat, lon):
                continue
            build_id = str(row.get("BUILD_ID") or row.get("OBJECTID") or f"{lat:.6f}_{lon:.6f}")
            address = str(row.get("PROP_ADDR") or "").strip()
            name = str(row.get("NAME") or address or f"FEMA Structure {build_id}").strip()
            batch.structures.append(
                StructureRecord(
                    anchor_key=f"fema:{build_id}",
                    county_fips=county_fips,
                    state_abbr=state_abbr,
                    name=name,
                    address=address,
                    lat=lat,
                    lon=lon,
                    footprint_sqft=sqft,
                    occupancy_class=f"{occ_cls}/{prim_occ}".strip("/"),
                    category=category,
                    source_anchor="fema_usa_structures",
                )
            )
    return batch


def ingest_fema_paths(paths: Iterable[Path]) -> NormalizedBatch:
    out = NormalizedBatch()
    for path in paths:
        if path.suffix.lower() in (".geojson", ".json"):
            out.extend(ingest_fema_geojson(path))
        elif path.suffix.lower() == ".csv":
            out.extend(ingest_fema_csv(path))
    return out

"""Overture Maps Places & Foursquare Open Source Places closed-POI ETL.

Detects quietly vacant commercial/civic venues (shuttered cinemas, stadiums,
department stores, malls, hotels, hospitals) from:
  - Overture Maps Places (`operating_status == 'permanently_closed'`)
  - Foursquare Open Source Places (`date_closed` non-empty)

Anti-noise spatial cross-filter:
  1. Rejects any closed POI within `ACTIVE_SUPPRESSION_METERS` (default 35 m) of an
     active (`open` / unclosed) POI so routine strip-mall tenant turnover is suppressed.
  2. When building footprint anchors (e.g. FEMA USA Structures / Overture Buildings)
     are provided, corroborates closed POIs against large non-residential footprints
     (>= `MIN_STANDALONE_SQFT`, default 15,000 sq ft) OR high-signal standalone venue
     categories (stadium, cinema, department_store, mall, hotel, hospital, etc.).
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
from pathlib import Path
from typing import Any, Iterable, Optional

from etl.counties import (
    normalize_county_fips,
    resolve_county_fips_by_coords,
    valid_coords,
)
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

ACTIVE_SUPPRESSION_METERS = 35.0
FOOTPRINT_SNAP_METERS = 65.0
MIN_STANDALONE_SQFT = 15_000.0

STANDALONE_VENUE_TOKENS = (
    "stadium",
    "arena",
    "ballpark",
    "cinema",
    "movie_theater",
    "movie theater",
    "theater",
    "theatre",
    "department_store",
    "department store",
    "shopping_mall",
    "shopping mall",
    "mall",
    "hotel",
    "motel",
    "resort",
    "hospital",
    "bowling",
    "convention",
    "warehouse",
    "factory",
    "supermarket",
    "big_box",
)


@dataclass(frozen=True)
class _PoiRecord:
    source: str
    poi_id: str
    name: str
    address: str
    state_abbr: Optional[str]
    county_fips: Optional[str]
    lat: float
    lon: float
    primary_category: str
    is_closed: bool
    closed_date: str
    footprint_sqft: Optional[float]


def _haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6_371_000.0
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return 2.0 * r * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


def _grid_cell(lat: float, lon: float, cell_deg: float = 0.001) -> tuple[int, int]:
    return (int(math.floor(lat / cell_deg)), int(math.floor(lon / cell_deg)))


def _parse_float(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _extract_overture_name(props: dict[str, Any]) -> str:
    names = props.get("names")
    if isinstance(names, dict):
        primary = names.get("primary")
        if isinstance(primary, str) and primary.strip():
            return primary.strip()
    for k in ("name", "primary_name", "title"):
        v = props.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip()
    return ""


def _extract_address_and_state(props: dict[str, Any]) -> tuple[str, Optional[str]]:
    addresses = props.get("addresses")
    if isinstance(addresses, list) and addresses and isinstance(addresses[0], dict):
        a0 = addresses[0]
        parts = [
            str(a0.get("freeform") or "").strip(),
            str(a0.get("locality") or "").strip(),
            str(a0.get("region") or "").strip(),
            str(a0.get("postcode") or "").strip(),
        ]
        addr = ", ".join(p for p in parts if p)
        region = str(a0.get("region") or "").strip().upper()
        return addr, (region if len(region) == 2 else None)

    freeform = str(props.get("address") or props.get("street") or "").strip()
    locality = str(props.get("locality") or props.get("city") or "").strip()
    region = str(props.get("region") or props.get("state") or props.get("state_abbr") or "").strip().upper()
    postcode = str(props.get("postcode") or props.get("zip") or "").strip()
    parts = [p for p in (freeform, locality, region, postcode) if p]
    return ", ".join(parts), (region if len(region) == 2 else None)


def _extract_category(props: dict[str, Any]) -> str:
    cats = props.get("categories")
    if isinstance(cats, dict):
        prim = cats.get("primary")
        if isinstance(prim, str) and prim.strip():
            return prim.strip().lower()
    elif isinstance(cats, list) and cats:
        return str(cats[0]).strip().lower()
    for k in ("primary_category", "category", "fsq_category_labels", "amenity"):
        v = props.get(k)
        if isinstance(v, list) and v:
            return str(v[0]).strip().lower()
        if isinstance(v, str) and v.strip():
            return v.strip().lower()
    return ""


def _classify_structure_category(raw_cat: str) -> str:
    c = raw_cat.lower()
    if any(t in c for t in ("hospital", "clinic", "medical", "nursing", "sanitarium")):
        return "medical"
    if any(t in c for t in ("military", "armory", "fort", "barracks")):
        return "military"
    if any(t in c for t in ("factory", "plant", "warehouse", "industrial", "mill", "refinery")):
        return "industrial"
    return "zombie_commercial"


def _is_standalone_venue(raw_cat: str) -> bool:
    c = raw_cat.lower()
    return any(tok in c for tok in STANDALONE_VENUE_TOKENS)


def _record_from_dict(
    props: dict[str, Any],
    geom: Optional[dict[str, Any]] = None,
    idx: int = 0,
) -> Optional[_PoiRecord]:
    lat = _parse_float(props.get("latitude") or props.get("lat"))
    lon = _parse_float(props.get("longitude") or props.get("lon") or props.get("lng"))
    if not valid_coords(lat, lon) and isinstance(geom, dict):
        coords = geom.get("coordinates")
        gtype = geom.get("type")
        if gtype == "Point" and isinstance(coords, list) and len(coords) >= 2:
            lon = _parse_float(coords[0])
            lat = _parse_float(coords[1])
        elif gtype == "Polygon" and coords and coords[0]:
            ring = coords[0]
            lon = sum(p[0] for p in ring) / len(ring)
            lat = sum(p[1] for p in ring) / len(ring)
    if not valid_coords(lat, lon):
        return None
    assert lat is not None and lon is not None

    op_status = str(props.get("operating_status") or "").strip().lower()
    date_closed = str(props.get("date_closed") or "").strip()

    if "fsq_place_id" in props or "date_closed" in props:
        source = "fsq_os_places"
        is_closed = bool(date_closed) and date_closed.lower() not in ("null", "none", "nan")
        poi_id = str(props.get("fsq_place_id") or props.get("id") or f"fsq_{idx}").strip()
    else:
        source = "overture_places"
        is_closed = op_status == "permanently_closed"
        poi_id = str(props.get("id") or props.get("gers_id") or f"ov_{idx}").strip()

    # Ignore temporarily_closed so seasonal closures do not pollute abandoned candidates
    if op_status == "temporarily_closed":
        return None

    name = _extract_overture_name(props)
    address, state_abbr = _extract_address_and_state(props)
    raw_cat = _extract_category(props)
    sqft = _parse_float(props.get("footprint_sqft") or props.get("sqfeet") or props.get("SQFEET"))
    county_fips = str(props.get("county_fips") or props.get("fips") or "").strip() or None

    return _PoiRecord(
        source=source,
        poi_id=poi_id,
        name=name or address or f"Closed Venue {poi_id}",
        address=address,
        state_abbr=state_abbr,
        county_fips=county_fips,
        lat=lat,
        lon=lon,
        primary_category=raw_cat,
        is_closed=is_closed,
        closed_date=date_closed[:10] if date_closed else "",
        footprint_sqft=sqft,
    )


def _load_records_from_file(path: Path) -> list[_PoiRecord]:
    out: list[_PoiRecord] = []
    suffix = path.suffix.lower()
    if suffix in (".geojson", ".json"):
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("features"), list):
            for idx, feat in enumerate(data["features"]):
                rec = _record_from_dict(feat.get("properties") or {}, feat.get("geometry"), idx)
                if rec:
                    out.append(rec)
        elif isinstance(data, list):
            for idx, item in enumerate(data):
                if isinstance(item, dict):
                    rec = _record_from_dict(item, item.get("geometry"), idx)
                    if rec:
                        out.append(rec)
    elif suffix in (".ndjson", ".jsonl"):
        with path.open("r", encoding="utf-8") as f:
            for idx, line in enumerate(f):
                line = line.strip()
                if not line:
                    continue
                item = json.loads(line)
                if isinstance(item, dict):
                    props = item.get("properties") if "properties" in item else item
                    rec = _record_from_dict(props or {}, item.get("geometry"), idx)
                    if rec:
                        out.append(rec)
    elif suffix == ".csv":
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            for idx, row in enumerate(csv.DictReader(f)):
                rec = _record_from_dict(row, None, idx)
                if rec:
                    out.append(rec)
    elif suffix == ".parquet":
        try:
            import pyarrow.parquet as pq  # type: ignore
        except ImportError:
            return out
        table = pq.read_table(path)
        for idx, row in enumerate(table.to_pylist()):
            rec = _record_from_dict(row, None, idx)
            if rec:
                out.append(rec)
    return out


def ingest_overture_fsq_paths(
    paths: Iterable[Path],
    footprint_anchors: Optional[Iterable[StructureRecord]] = None,
    active_suppression_m: float = ACTIVE_SUPPRESSION_METERS,
    min_standalone_sqft: float = MIN_STANDALONE_SQFT,
) -> NormalizedBatch:
    """Ingest Overture Places & FSQ OS Places files with active-POI suppression and footprint matching."""
    all_pois: list[_PoiRecord] = []
    for p in paths:
        all_pois.extend(_load_records_from_file(p))

    active_grid: dict[tuple[int, int], list[tuple[float, float]]] = {}
    closed_pois: list[_PoiRecord] = []
    for poi in all_pois:
        if poi.is_closed:
            closed_pois.append(poi)
        else:
            cell = _grid_cell(poi.lat, poi.lon)
            active_grid.setdefault(cell, []).append((poi.lat, poi.lon))

    fp_grid: dict[tuple[int, int], list[StructureRecord]] = {}
    has_footprints = False
    if footprint_anchors is not None:
        for st in footprint_anchors:
            if st.footprint_sqft is not None and st.footprint_sqft >= min_standalone_sqft:
                has_footprints = True
                cell = _grid_cell(st.lat, st.lon)
                fp_grid.setdefault(cell, []).append(st)

    def _has_nearby_active(lat: float, lon: float) -> bool:
        cx, cy = _grid_cell(lat, lon)
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                for alat, alon in active_grid.get((cx + dx, cy + dy), ()):
                    if _haversine_m(lat, lon, alat, alon) <= active_suppression_m:
                        return True
        return False

    def _find_large_footprint(lat: float, lon: float) -> Optional[StructureRecord]:
        cx, cy = _grid_cell(lat, lon)
        best: Optional[tuple[float, StructureRecord]] = None
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                for st in fp_grid.get((cx + dx, cy + dy), ()):
                    d = _haversine_m(lat, lon, st.lat, st.lon)
                    if d <= FOOTPRINT_SNAP_METERS and (best is None or d < best[0]):
                        best = (d, st)
        return best[1] if best else None

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    batch = NormalizedBatch()

    for poi in closed_pois:
        if _has_nearby_active(poi.lat, poi.lon):
            continue

        matched_fp = _find_large_footprint(poi.lat, poi.lon) if has_footprints else None
        sqft = poi.footprint_sqft or (matched_fp.footprint_sqft if matched_fp else None)
        qualifies = (
            _is_standalone_venue(poi.primary_category)
            or (sqft is not None and sqft >= min_standalone_sqft)
        )
        if not qualifies:
            continue

        norm = (
            normalize_county_fips(poi.county_fips, poi.state_abbr)
            or (
                (matched_fp.state_abbr, matched_fp.county_fips)
                if matched_fp is not None
                else None
            )
            or resolve_county_fips_by_coords(poi.lat, poi.lon, poi.state_abbr)
        )
        if not norm:
            continue
        state_abbr, county_fips = norm

        anchor_key = f"{poi.source}:{poi.poi_id}"
        category = _classify_structure_category(poi.primary_category)
        observed = poi.closed_date or today
        corroboration = (
            f"corroborated with {int(sqft):,} sq ft footprint, 0 active POIs within {int(active_suppression_m)}m"
            if sqft
            else f"standalone venue ({poi.primary_category or 'commercial'}), 0 active POIs within {int(active_suppression_m)}m"
        )
        summary = f"{poi.source} permanently closed POI ({corroboration})"

        batch.structures.append(
            StructureRecord(
                anchor_key=anchor_key,
                county_fips=county_fips,
                state_abbr=state_abbr,
                name=poi.name,
                address=poi.address,
                lat=poi.lat,
                lon=poi.lon,
                footprint_sqft=sqft,
                occupancy_class=poi.primary_category,
                category=category,
                source_anchor=poi.source,
            )
        )
        batch.signals.append(
            SignalRecord(
                signal_key=f"{poi.source}:{poi.poi_id}:closed",
                anchor_key=anchor_key,
                source_id=poi.source,
                signal_type="closed_poi_corroborated",
                weight=35,
                summary=summary,
                observed_at=observed,
                raw_metadata=json.dumps(
                    {
                        "source": poi.source,
                        "poi_id": poi.poi_id,
                        "primary_category": poi.primary_category,
                        "closed_date": poi.closed_date,
                        "footprint_sqft": sqft,
                    }
                ),
            )
        )

    return batch

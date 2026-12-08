"""Abandoned Rail Corridor Spatial Join — tags FEMA industrial/commercial structures within 100m."""

from __future__ import annotations

from collections import defaultdict
import json
import math
from pathlib import Path
from typing import Iterable, Optional

from etl.counties import normalize_county_fips
from etl.schema import SignalRecord, StructureRecord

_METERS_PER_DEG_LAT = 111_320.0
_CELL_DEG = 0.01  # ~1.1 km grid cell


def _segment_point_distance_m(
    plat: float,
    plon: float,
    lat1: float,
    lon1: float,
    lat2: float,
    lon2: float,
) -> float:
    cos_lat = max(0.05, math.cos(math.radians(plat)))
    kx = _METERS_PER_DEG_LAT * cos_lat
    ky = _METERS_PER_DEG_LAT

    ax = (lon1 - plon) * kx
    ay = (lat1 - plat) * ky
    bx = (lon2 - plon) * kx
    by = (lat2 - plat) * ky

    dx = bx - ax
    dy = by - ay
    denom = dx * dx + dy * dy
    if denom <= 1e-12:
        return math.hypot(ax, ay)
    t = max(0.0, min(1.0, -(ax * dx + ay * dy) / denom))
    cx = ax + t * dx
    cy = ay + t * dy
    return math.hypot(cx, cy)


def _iter_line_segments(geom: dict) -> list[tuple[float, float, float, float]]:
    gtype = geom.get("type")
    coords = geom.get("coordinates")
    if not coords:
        return []
    segs: list[tuple[float, float, float, float]] = []
    if gtype == "Point" and len(coords) >= 2:
        lat, lon = float(coords[1]), float(coords[0])
        segs.append((lat, lon, lat, lon))
    elif gtype == "LineString" and len(coords) >= 2:
        for a, b in zip(coords, coords[1:]):
            segs.append((float(a[1]), float(a[0]), float(b[1]), float(b[0])))
    elif gtype == "MultiLineString":
        for line in coords:
            if len(line) >= 2:
                for a, b in zip(line, line[1:]):
                    segs.append((float(a[1]), float(a[0]), float(b[1]), float(b[0])))
    return segs


def build_orphaned_rail_signals(
    fema_structures: list[StructureRecord],
    stb_rail_paths: Iterable[Path],
    max_distance_meters: float = 100.0,
) -> list[SignalRecord]:
    """Emit `orphaned_rail_structure` signals for FEMA structures <= `max_distance_meters` from abandoned rail."""
    if not fema_structures:
        return []

    grid: dict[tuple[str, int, int], list[tuple[float, float, float, float, str, str]]] = defaultdict(list)

    for path in stb_rail_paths:
        if path.suffix.lower() not in (".geojson", ".json"):
            continue
        data = json.loads(path.read_text(encoding="utf-8"))
        for feat in data.get("features") or []:
            props = feat.get("properties") or {}
            geom = feat.get("geometry") or {}
            net = str(props.get("NET") or "").strip().upper()
            if net and net not in ("A", "X"):
                continue
            norm = normalize_county_fips(
                props.get("STCNTYFIPS") or props.get("COUNTY_FIPS"),
                props.get("STATEAB") or props.get("STATE"),
                props.get("CNTYFIPS"),
            )
            if not norm:
                continue
            _, county_fips = norm
            arc_id = str(props.get("FRAARCID") or props.get("OBJECTID") or "").strip()
            owner = str(props.get("RROWNER1") or props.get("OWNER") or "Unknown Carrier").strip()
            subdiv = str(props.get("SUBDIV") or "").strip()
            corridor_label = f"{owner} {subdiv}".strip()

            for lat1, lon1, lat2, lon2 in _iter_line_segments(geom):
                min_gx = math.floor(min(lon1, lon2) / _CELL_DEG)
                max_gx = math.floor(max(lon1, lon2) / _CELL_DEG)
                min_gy = math.floor(min(lat1, lat2) / _CELL_DEG)
                max_gy = math.floor(max(lat1, lat2) / _CELL_DEG)
                # Guard against huge malformed lines blowing up memory
                if (max_gx - min_gx) * (max_gy - min_gy) > 2500:
                    continue
                entry = (lat1, lon1, lat2, lon2, corridor_label, arc_id)
                for gx in range(min_gx, max_gx + 1):
                    for gy in range(min_gy, max_gy + 1):
                        grid[(county_fips, gx, gy)].append(entry)

    if not grid:
        return []

    signals: list[SignalRecord] = []
    for st in fema_structures:
        gx = math.floor(st.lon / _CELL_DEG)
        gy = math.floor(st.lat / _CELL_DEG)
        best: Optional[tuple[float, str, str]] = None
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                for lat1, lon1, lat2, lon2, label, arc_id in grid.get((st.county_fips, gx + dx, gy + dy), ()):
                    dist = _segment_point_distance_m(st.lat, st.lon, lat1, lon1, lat2, lon2)
                    if dist <= max_distance_meters and (best is None or dist < best[0]):
                        best = (dist, label, arc_id)
        if best is not None:
            dist, label, arc_id = best
            signals.append(
                SignalRecord(
                    signal_key=f"rail_orphan:{st.anchor_key}",
                    anchor_key=st.anchor_key,
                    source_id="rail_corridor_join",
                    signal_type="orphaned_rail_structure",
                    weight=30,
                    summary=f"Within {dist:.0f}m of abandoned/out-of-service rail corridor ({label}, arc {arc_id})",
                    observed_at="2025-01-01",
                    raw_metadata=json.dumps(
                        {
                            "distance_m": round(dist, 1),
                            "corridor": label,
                            "fraarcid": arc_id,
                        }
                    ),
                )
            )
    return signals

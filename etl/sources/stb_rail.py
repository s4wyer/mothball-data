"""Surface Transportation Board (STB) Rail Abandonment & FRA/BTS Abandoned Rail ETL."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Optional

from etl.counties import normalize_county_fips, resolve_county_fips_by_name, valid_coords
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

BTS_ABANDONED_RAIL_ENDPOINT = (
    "https://services.arcgis.com/xOi1kZaI0eWDREZv/ArcGIS/rest/services/"
    "NTAD_North_American_Rail_Network_Lines/FeatureServer/0/query"
)


def _to_float(val: object) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _line_midpoint(geom: dict) -> tuple[Optional[float], Optional[float]]:
    """Return midpoint (lat, lon) of a GeoJSON Point, LineString, or MultiLineString."""
    gtype = geom.get("type")
    coords = geom.get("coordinates")
    if not coords:
        return None, None
    if gtype == "Point" and len(coords) >= 2:
        return _to_float(coords[1]), _to_float(coords[0])
    if gtype == "LineString" and len(coords) >= 1:
        mid = coords[len(coords) // 2]
        return _to_float(mid[1]), _to_float(mid[0])
    if gtype == "MultiLineString" and coords and coords[0]:
        seg = coords[0]
        mid = seg[len(seg) // 2]
        return _to_float(mid[1]), _to_float(mid[0])
    return None, None


def ingest_stb_rail(path: Path) -> NormalizedBatch:
    """Ingest STB AB-series rail abandonment CSVs or BTS/FRA abandoned rail GeoJSON."""
    batch = NormalizedBatch()

    if path.suffix.lower() in (".geojson", ".json"):
        data = json.loads(path.read_text(encoding="utf-8"))
        for feat in data.get("features", []):
            props = feat.get("properties") or {}
            geom = feat.get("geometry") or {}
            net = str(props.get("NET") or "").strip().upper()
            # NET codes: 'A' = Abandoned, 'X' = Out of Service
            if net and net not in ("A", "X"):
                continue

            norm = normalize_county_fips(
                props.get("STCNTYFIPS") or props.get("COUNTY_FIPS"),
                props.get("STATEAB") or props.get("STATE"),
                props.get("CNTYFIPS"),
            )
            if not norm:
                continue
            state_abbr, county_fips = norm

            lat, lon = _line_midpoint(geom)
            if not valid_coords(lat, lon):
                continue

            arc_id = str(props.get("FRAARCID") or props.get("OBJECTID") or "").strip()
            if not arc_id:
                continue
            owner = str(props.get("RROWNER1") or props.get("OWNER") or "Unknown Carrier").strip()
            subdiv = str(props.get("SUBDIV") or "").strip()
            status_lbl = "Abandoned" if net == "A" else "Out of Service"
            name = f"{owner} {subdiv} Rail Corridor ({status_lbl})".replace("  ", " ").strip()
            anchor_key = f"stb_rail:fra:{arc_id}"

            batch.structures.append(
                StructureRecord(
                    anchor_key=anchor_key,
                    county_fips=county_fips,
                    state_abbr=state_abbr,
                    name=name,
                    address=f"{subdiv}, {state_abbr}".strip(", "),
                    lat=lat,
                    lon=lon,
                    occupancy_class=f"Rail Corridor ({status_lbl})",
                    category="industrial",
                    source_anchor="stb_rail_abandonment",
                )
            )
            batch.signals.append(
                SignalRecord(
                    signal_key=f"stb_rail:fra:{arc_id}",
                    anchor_key=anchor_key,
                    source_id="stb_rail_abandonment",
                    signal_type="regulatory_death_certificate",
                    weight=50 if net == "A" else 35,
                    summary=f"FRA/STB {status_lbl} rail right-of-way (Carrier: {owner}, FRA Arc {arc_id})",
                    observed_at="2025-01-01",
                    raw_metadata=json.dumps({"fraarcid": arc_id, "rrowner": owner, "net": net, "subdiv": subdiv}),
                )
            )
        return batch

    # CSV path: STB AB-series abandonment filings
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            norm = normalize_county_fips(
                row.get("COUNTY_FIPS") or row.get("FIPS"),
                row.get("STATE") or row.get("STATE_ABBR"),
                row.get("COUNTY_CD"),
            ) or resolve_county_fips_by_name(row.get("STATE") or row.get("STATE_ABBR"), row.get("COUNTY"))
            if not norm:
                continue
            state_abbr, county_fips = norm

            lat = _to_float(row.get("LATITUDE") or row.get("LAT"))
            lon = _to_float(row.get("LONGITUDE") or row.get("LON"))
            if not valid_coords(lat, lon):
                continue

            docket = str(row.get("DOCKET_NO") or row.get("STB_DOCKET") or "").strip()
            if not docket:
                continue
            carrier = str(row.get("CARRIER") or "Rail Carrier").strip()
            line_desc = str(row.get("LINE_NAME") or row.get("DESCRIPTION") or f"STB Docket {docket}").strip()
            dec_date = str(row.get("DECISION_DATE") or row.get("FILING_DATE") or "2025-01-01")[:10]
            anchor_key = f"stb_rail:docket:{docket}"

            batch.structures.append(
                StructureRecord(
                    anchor_key=anchor_key,
                    county_fips=county_fips,
                    state_abbr=state_abbr,
                    name=f"{carrier} — {line_desc}",
                    address=f"{row.get('COUNTY', '')}, {state_abbr}".strip(", "),
                    lat=lat,
                    lon=lon,
                    occupancy_class="STB Rail Abandonment",
                    category="industrial",
                    source_anchor="stb_rail_abandonment",
                )
            )
            batch.signals.append(
                SignalRecord(
                    signal_key=f"stb_rail:docket:{docket}",
                    anchor_key=anchor_key,
                    source_id="stb_rail_abandonment",
                    signal_type="regulatory_death_certificate",
                    weight=50,
                    summary=f"STB rail abandonment filing {docket} ({carrier}: {line_desc})",
                    observed_at=dec_date,
                    raw_metadata=json.dumps({"docket": docket, "carrier": carrier}),
                )
            )

    return batch

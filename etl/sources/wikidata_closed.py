"""Wikidata Closed & Abandoned Venues ETL.

Ingests notable closed/abandoned physical venues (stadiums, arenas, malls,
hospitals, hotels, factories, theaters) carrying Wikidata closure or
conservation-state properties:
  - P3999 (date of official closure)
  - P576  (dissolved, abolished or demolished date — only if NOT demolished)
  - P5816 (state of conservation: abandoned / vacant / in disrepair)

Strictly excludes entities whose P5816 state of conservation is demolished/destroyed
(Q56556915 or label containing "demolish" / "destroy").
"""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import Any, Optional

from etl.counties import (
    normalize_county_fips,
    resolve_county_fips_by_coords,
    valid_coords,
)
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

WIKIDATA_SPARQL_ENDPOINT = "https://query.wikidata.org/sparql"

DEMOLISHED_QIDS = {
    "Q56556915",  # demolished or destroyed
    "Q19860854",  # destroyed
    "Q109607",    # ruins (kept only if explicitly standing; excluded here when paired with destroyed)
}
DEMOLISHED_TOKENS = ("demolish", "destroyed", "razed", "no longer exists")

_WKT_POINT_RE = re.compile(r"Point\(\s*([+-]?\d+(?:\.\d+)?)\s+([+-]?\d+(?:\.\d+)?)\s*\)", re.I)


def _parse_wkt_point(wkt: str) -> tuple[Optional[float], Optional[float]]:
    m = _WKT_POINT_RE.search(wkt or "")
    if not m:
        return None, None
    return float(m.group(2)), float(m.group(1))


def _parse_float(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _qid_from_uri(uri: str) -> str:
    s = (uri or "").strip()
    if "/" in s:
        s = s.rsplit("/", 1)[-1]
    return s


def _classify_venue(label: str, instance_label: str) -> str:
    hay = f"{label} {instance_label}".lower()
    if any(
        t in hay
        for t in (
            "ghost town",
            "abandoned village",
            "abandoned settlement",
            "mining town",
            "former settlement",
            "ruins",
        )
    ):
        return "ghost_town"
    if any(t in hay for t in ("hospital", "sanatorium", "asylum", "medical", "clinic")):
        return "medical"
    if any(t in hay for t in ("fort", "base", "airfield", "arsenal", "bunker", "military", "armory")):
        return "military"
    if any(
        t in hay
        for t in (
            "stadium",
            "ballpark",
            "arena",
            "mall",
            "theater",
            "theatre",
            "cinema",
            "hotel",
            "department store",
            "store",
            "resort",
            "amusement park",
            "theme park",
            "ski area",
            "ski resort",
            "park",
        )
    ):
        return "zombie_commercial"
    return "industrial"


def _is_demolished(state_uri: str, state_label: str) -> bool:
    qid = _qid_from_uri(state_uri)
    if qid in ("Q56556915", "Q19860854"):
        return True
    sl = (state_label or "").lower()
    return any(tok in sl for tok in DEMOLISHED_TOKENS)


def _binding_val(row: dict[str, Any], key: str) -> str:
    v = row.get(key)
    if isinstance(v, dict):
        return str(v.get("value") or "").strip()
    return str(v or "").strip()


def _iter_rows(path: Path) -> list[dict[str, Any]]:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            return list(csv.DictReader(f))
    if suffix in (".jsonl", ".ndjson"):
        rows: list[dict[str, Any]] = []
        with path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
        return rows
    data = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(data, dict) and isinstance(data.get("results"), dict):
        return data["results"].get("bindings") or []
    if isinstance(data, dict) and isinstance(data.get("features"), list):
        out: list[dict[str, Any]] = []
        for feat in data["features"]:
            props = dict(feat.get("properties") or {})
            geom = feat.get("geometry") or {}
            if geom.get("type") == "Point" and isinstance(geom.get("coordinates"), list):
                props.setdefault("lon", geom["coordinates"][0])
                props.setdefault("lat", geom["coordinates"][1])
            out.append(props)
        return out
    if isinstance(data, list):
        return data
    return []


def ingest_wikidata_closed(path: Path) -> NormalizedBatch:
    """Ingest Wikidata SPARQL JSON / GeoJSON / JSONL / CSV closed venue records."""
    batch = NormalizedBatch()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    for idx, row in enumerate(_iter_rows(path)):
        state_uri = _binding_val(row, "state") or _binding_val(row, "state_qid")
        state_label = _binding_val(row, "stateLabel") or _binding_val(row, "state_label")
        if _is_demolished(state_uri, state_label):
            continue

        closed_date = (
            _binding_val(row, "closed")
            or _binding_val(row, "closed_date")
            or _binding_val(row, "dissolved")
        )
        instance_label = _binding_val(row, "instanceLabel") or _binding_val(row, "type")
        inst_l = instance_label.lower()
        is_ghost_type = "ghost town" in inst_l or "abandoned" in inst_l
        # Require an explicit closure/dissolution date, a non-demolished conservation state, or a ghost-town class
        if not closed_date and not state_label and not is_ghost_type:
            continue

        lat = _parse_float(_binding_val(row, "lat") or _binding_val(row, "latitude"))
        lon = _parse_float(_binding_val(row, "lon") or _binding_val(row, "longitude"))
        if not valid_coords(lat, lon):
            lat, lon = _parse_wkt_point(_binding_val(row, "coord"))
        if not valid_coords(lat, lon):
            continue
        assert lat is not None and lon is not None

        raw_state = _binding_val(row, "state_abbr") or _binding_val(row, "stateAbbr")
        raw_fips = _binding_val(row, "county_fips") or _binding_val(row, "countyFips")
        norm = normalize_county_fips(raw_fips, raw_state) or resolve_county_fips_by_coords(
            lat, lon, raw_state or None
        )
        if not norm:
            continue
        state_abbr, county_fips = norm

        qid = _qid_from_uri(_binding_val(row, "item") or _binding_val(row, "qid")) or f"row_{idx}"
        label = _binding_val(row, "itemLabel") or _binding_val(row, "name") or f"Wikidata Venue {qid}"
        address = _binding_val(row, "address")
        observed = closed_date[:10] if len(closed_date) >= 10 else today

        anchor_key = f"wikidata:{qid}"
        summary_parts = [f"Wikidata {qid}"]
        if closed_date:
            summary_parts.append(f"closed {observed}")
        if state_label:
            summary_parts.append(f"state={state_label}")
        if instance_label:
            summary_parts.append(f"type={instance_label}")

        batch.structures.append(
            StructureRecord(
                anchor_key=anchor_key,
                county_fips=county_fips,
                state_abbr=state_abbr,
                name=label,
                address=address,
                lat=lat,
                lon=lon,
                occupancy_class=instance_label,
                category=_classify_venue(label, instance_label),
                source_anchor="wikidata_closed",
            )
        )
        batch.signals.append(
            SignalRecord(
                signal_key=f"wikidata:{qid}:closed",
                anchor_key=anchor_key,
                source_id="wikidata_closed",
                signal_type="wikidata_closed_venue",
                weight=30,
                summary=" — ".join(summary_parts),
                observed_at=observed,
                raw_metadata=json.dumps(
                    {
                        "qid": qid,
                        "closed_date": closed_date,
                        "state_label": state_label,
                        "instance_label": instance_label,
                    }
                ),
            )
        )

    return batch

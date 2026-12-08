"""Cinema Treasures Standing Closed Theaters ETL.

Ingests standing closed movie theaters from Cinema Treasures exports/fetches
(GeoJSON, CSV, or raw listing HTML) while strictly excluding demolished,
open, renovating, or restoring venues.
"""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import html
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

_TR_RE = re.compile(r"<tr\b[^>]*data-lat=.*?</tr>", re.S | re.I)
_ATTR_RE = re.compile(r'data-(id|lat|lng|name|address|category)="([^"]*)"', re.I)
_STATUS_TD_RE = re.compile(r'<td\s+class="status"[^>]*>(.*?)</td>', re.S | re.I)
_STATE_RE = re.compile(r",\s*([A-Z]{2})\b")


def _parse_float(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _clean_address(raw: str) -> str:
    text = html.unescape(raw or "")
    text = re.sub(r"<br\s*/?>", ", ", text, flags=re.I)
    text = re.sub(r"<[^>]+>", "", text)
    parts = [p.strip() for p in text.split(",") if p.strip() and p.strip().lower() != "united states"]
    return ", ".join(parts)


def parse_cinema_treasures_html(page_html: str) -> list[dict[str, Any]]:
    """Extract theater rows with coordinates and status from a Cinema Treasures listing page."""
    rows: list[dict[str, Any]] = []
    for tr in _TR_RE.findall(page_html):
        attrs = {k.lower(): html.unescape(v) for k, v in _ATTR_RE.findall(tr)}
        lat = _parse_float(attrs.get("lat"))
        lon = _parse_float(attrs.get("lng"))
        tid = (attrs.get("id") or "").strip()
        name = (attrs.get("name") or "").strip()
        if not tid or not valid_coords(lat, lon):
            continue
        st_m = _STATUS_TD_RE.search(tr)
        status = re.sub(r"\s+", " ", st_m.group(1)).strip() if st_m else (attrs.get("category") or "Closed")
        addr = _clean_address(attrs.get("address") or "")
        st_abbr_m = _STATE_RE.search(addr)
        rows.append(
            {
                "theater_id": tid,
                "name": name or f"Closed Cinema #{tid}",
                "address": addr,
                "state_abbr": st_abbr_m.group(1) if st_abbr_m else "",
                "lat": lat,
                "lon": lon,
                "status": status,
                "url": f"https://cinematreasures.org/theaters/{tid}",
            }
        )
    return rows


def _is_standing_closed(status: str, is_demolished: Any = False) -> bool:
    if isinstance(is_demolished, bool) and is_demolished:
        return False
    if isinstance(is_demolished, str) and is_demolished.strip().lower() in ("true", "1", "yes"):
        return False
    s = (status or "").strip().lower()
    if any(bad in s for bad in ("demolish", "open", "showing", "renovat", "restor", "razed")):
        return False
    return "closed" in s or s == ""


def _iter_rows(path: Path) -> list[dict[str, Any]]:
    suffix = path.suffix.lower()
    if suffix in (".html", ".htm"):
        return parse_cinema_treasures_html(path.read_text(encoding="utf-8", errors="replace"))
    if suffix == ".csv":
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            return list(csv.DictReader(f))
    data = json.loads(path.read_text(encoding="utf-8"))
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


def ingest_cinema_treasures(path: Path) -> NormalizedBatch:
    """Ingest standing closed Cinema Treasures records into a NormalizedBatch."""
    batch = NormalizedBatch()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    for idx, row in enumerate(_iter_rows(path)):
        status = str(row.get("status") or "Closed")
        if not _is_standing_closed(status, row.get("demolished")):
            continue

        lat = _parse_float(row.get("lat") or row.get("latitude"))
        lon = _parse_float(row.get("lon") or row.get("lng") or row.get("longitude"))
        if not valid_coords(lat, lon):
            continue
        assert lat is not None and lon is not None

        raw_addr = _clean_address(str(row.get("address") or ""))
        raw_state = str(row.get("state_abbr") or row.get("state") or "").strip().upper()
        if not raw_state:
            m = _STATE_RE.search(raw_addr)
            if m:
                raw_state = m.group(1)
        raw_fips = str(row.get("county_fips") or row.get("fips") or "").strip()

        norm = normalize_county_fips(raw_fips, raw_state) or resolve_county_fips_by_coords(
            lat, lon, raw_state or None
        )
        if not norm:
            continue
        state_abbr, county_fips = norm

        tid = str(row.get("theater_id") or row.get("id") or f"ct_{idx}").strip()
        name = str(row.get("name") or raw_addr or f"Closed Cinema #{tid}").strip()
        closed_year = str(row.get("closed_year") or "").strip()
        observed = f"{closed_year}-01-01" if len(closed_year) == 4 and closed_year.isdigit() else today

        anchor_key = f"cinema_treasures:{tid}"
        batch.structures.append(
            StructureRecord(
                anchor_key=anchor_key,
                county_fips=county_fips,
                state_abbr=state_abbr,
                name=name,
                address=raw_addr,
                lat=lat,
                lon=lon,
                occupancy_class="Cinema / Theater",
                category="zombie_commercial",
                source_anchor="cinema_treasures",
            )
        )
        batch.signals.append(
            SignalRecord(
                signal_key=f"cinema_treasures:{tid}:closed",
                anchor_key=anchor_key,
                source_id="cinema_treasures",
                signal_type="closed_venue_directory",
                weight=35,
                summary=f"Cinema Treasures standing closed theater (#{tid}, status={status})",
                observed_at=observed,
                raw_metadata=json.dumps(
                    {
                        "theater_id": tid,
                        "status": status,
                        "url": row.get("url") or f"https://cinematreasures.org/theaters/{tid}",
                    }
                ),
            )
        )

    return batch

"""DOL / MSHA Abandoned & Non-Producing Mines and Processing Facilities ETL."""

from __future__ import annotations

import csv
import io
import json
from pathlib import Path
from typing import Optional
import zipfile

from etl.counties import (
    normalize_county_fips,
    resolve_county_fips_by_coords,
    resolve_county_fips_by_name,
    valid_coords,
)
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

MSHA_MINES_ZIP_URL = "https://arlweb.msha.gov/OpenGovernmentData/DataSets/Mines.zip"

ALLOWED_STATUSES = {"Abandoned", "Abandoned and Sealed", "NonProducing"}
ALLOWED_MINE_TYPES = {"Facility", "Underground"}


def _to_float(val: object) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _parse_msha_date(raw: Optional[str]) -> str:
    s = (raw or "").strip()
    if len(s) >= 10 and s[2] == "/" and s[5] == "/":
        mm, dd, yyyy = s[0:2], s[3:5], s[6:10]
        if mm.isdigit() and dd.isdigit() and yyyy.isdigit():
            return f"{yyyy}-{mm}-{dd}"
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    return "2025-01-01"


def _iter_msha_rows(path: Path) -> list[dict[str, str]]:
    suffix = path.suffix.lower()
    if suffix == ".zip":
        with zipfile.ZipFile(path, "r") as zf:
            members = [n for n in zf.namelist() if n.lower().endswith(".txt")]
            if not members:
                return []
            with zf.open(members[0], "r") as raw_f:
                text = io.TextIOWrapper(raw_f, encoding="latin-1", newline="")
                return list(csv.DictReader(text, delimiter="|"))
    delim = "|" if suffix == ".txt" else ","
    with path.open("r", encoding="latin-1", newline="") as f:
        return list(csv.DictReader(f, delimiter=delim))


def ingest_msha_mines(path: Path) -> NormalizedBatch:
    """Ingest MSHA Mines.zip / Mines.txt / CSV filtered to Abandoned/NonProducing Facility & Underground sites."""
    batch = NormalizedBatch()

    for row in _iter_msha_rows(path):
        status = (row.get("CURRENT_MINE_STATUS") or "").strip()
        if status not in ALLOWED_STATUSES:
            continue
        mine_type = (row.get("CURRENT_MINE_TYPE") or "").strip()
        if mine_type not in ALLOWED_MINE_TYPES:
            continue

        lat = _to_float(row.get("LATITUDE") or row.get("LAT"))
        lon = _to_float(row.get("LONGITUDE") or row.get("LON"))
        if not valid_coords(lat, lon):
            continue
        assert lat is not None and lon is not None

        state_raw = (row.get("STATE") or "").strip().upper()
        cnty_cd = (row.get("FIPS_CNTY_CD") or "").strip()
        cnty_nm = (row.get("FIPS_CNTY_NM") or "").strip()
        norm = (
            normalize_county_fips(None, state_raw, cnty_cd)
            or resolve_county_fips_by_name(state_raw, cnty_nm)
            or resolve_county_fips_by_coords(lat, lon, state_raw or None)
        )
        if not norm:
            continue
        state_abbr, county_fips = norm

        mine_id = (row.get("MINE_ID") or "").strip()
        if not mine_id:
            continue
        name = (row.get("CURRENT_MINE_NAME") or f"MSHA Mine {mine_id}").strip()
        sic = (row.get("PRIMARY_SIC") or "").strip()
        nearest_town = (row.get("NEAREST_TOWN") or "").strip()
        address = ", ".join(p for p in (nearest_town, state_abbr) if p)
        observed = _parse_msha_date(row.get("CURRENT_STATUS_DT"))
        weight = 35 if mine_type == "Facility" else 30
        anchor_key = f"msha:{mine_id}"

        batch.structures.append(
            StructureRecord(
                anchor_key=anchor_key,
                county_fips=county_fips,
                state_abbr=state_abbr,
                name=name,
                address=address,
                lat=lat,
                lon=lon,
                occupancy_class=f"MSHA {mine_type}" + (f" ({sic})" if sic else ""),
                category="industrial",
                source_anchor="msha_abandoned_mines",
            )
        )
        batch.signals.append(
            SignalRecord(
                signal_key=f"msha:{mine_id}:status",
                anchor_key=anchor_key,
                source_id="msha_abandoned_mines",
                signal_type="msha_abandoned_mine",
                weight=weight,
                summary=f"MSHA {status} {mine_type} (ID {mine_id}"
                + (f", SIC: {sic}" if sic else "")
                + ")",
                observed_at=observed,
                raw_metadata=json.dumps(
                    {
                        "mine_id": mine_id,
                        "status": status,
                        "mine_type": mine_type,
                        "primary_sic": sic,
                    }
                ),
            )
        )

    return batch

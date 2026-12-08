"""USACE National Inventory of Dams (NID) — Distressed, Abandoned, & Mill/Hydro Dams ETL."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Optional

from etl.counties import (
    normalize_state_abbr,
    resolve_county_fips_by_coords,
    resolve_county_fips_by_name,
    valid_coords,
)
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

USACE_NID_CSV_URL = "https://nid.sec.usace.army.mil/api/nation/csv"

INDUSTRIAL_PURPOSES = {"Hydroelectric", "Tailings", "Navigation", "Water Supply", "Other"}
DISTRESSED_OP_STATUSES = {
    "Enforcement Pending/Ongoing",
    "Under Investigation, Planning, Permitting, or Design for Remediation",
    "Under Remediation",
}
DRAINS_PURPOSES = {"Hydroelectric", "Water Supply", "Navigation"}
NAME_ABANDONED_TOKENS = ("abandoned", "breached", "decommissioned", "mill dam", "old mill")
DRAINS_NAME_TOKENS = ("hydro", "canal", "lock", "mill")


def _to_float(val: object) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _parse_nid_date(raw: Optional[str]) -> str:
    s = (raw or "").strip()
    if len(s) >= 10 and s[2] == "/" and s[5] == "/":
        mm, dd, yyyy = s[0:2], s[3:5], s[6:10]
        if mm.isdigit() and dd.isdigit() and yyyy.isdigit():
            return f"{yyyy}-{mm}-{dd}"
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    return "2025-01-01"


def _is_distressed_dam(row: dict[str, str]) -> bool:
    op = (row.get("Operational Status") or "").strip()
    if op == "Normal Operations":
        return False
    cond = (row.get("Condition Assessment") or "").strip()
    purp = (row.get("Primary Purpose") or "").strip()
    if cond in ("Unsatisfactory", "Poor") and purp in INDUSTRIAL_PURPOSES:
        return True
    if cond == "Unsatisfactory" and op in DISTRESSED_OP_STATUSES:
        return True
    names_hay = " ".join(
        (
            row.get("Dam Name") or "",
            row.get("Former Names") or "",
            row.get("Other Names") or "",
        )
    ).lower()
    if any(tok in names_hay for tok in NAME_ABANDONED_TOKENS) and cond not in ("Satisfactory", "Fair"):
        return True
    return False


def ingest_usace_nid(path: Path) -> NormalizedBatch:
    """Ingest USACE National Inventory of Dams CSV, skipping leading metadata lines."""
    batch = NormalizedBatch()

    with path.open("r", encoding="utf-8-sig", newline="") as f:
        lines = f.readlines()

    header_idx: Optional[int] = None
    for idx, line in enumerate(lines[:10]):
        if "NID ID" in line and "Dam Name" in line:
            header_idx = idx
            break
    if header_idx is None:
        return batch

    reader = csv.DictReader(lines[header_idx:])
    for row in reader:
        if not _is_distressed_dam(row):
            continue

        lat = _to_float(row.get("Latitude"))
        lon = _to_float(row.get("Longitude"))
        if not valid_coords(lat, lon):
            continue
        assert lat is not None and lon is not None

        state_abbr = normalize_state_abbr(row.get("State"))
        county_name = (row.get("County") or "").strip()
        norm = resolve_county_fips_by_name(state_abbr, county_name) or resolve_county_fips_by_coords(
            lat, lon, state_abbr
        )
        if not norm:
            continue
        resolved_state, county_fips = norm

        nid_id = (row.get("NID ID") or "").strip()
        if not nid_id:
            continue
        dam_name = (row.get("Dam Name") or f"NID Dam {nid_id}").strip()
        city = (row.get("City") or "").strip()
        river = (row.get("River or Stream Name") or "").strip()
        address = ", ".join(p for p in (city, county_name, resolved_state) if p)

        purp = (row.get("Primary Purpose") or "").strip()
        cond = (row.get("Condition Assessment") or "").strip()
        op = (row.get("Operational Status") or "").strip()
        observed = _parse_nid_date(
            row.get("Operational Status Date") or row.get("Condition Assessment Date")
        )

        name_l = dam_name.lower()
        category = (
            "drains"
            if purp in DRAINS_PURPOSES or any(tok in name_l for tok in DRAINS_NAME_TOKENS)
            else "industrial"
        )
        weight = 35 if cond == "Unsatisfactory" else 30
        anchor_key = f"usace_nid:{nid_id}"

        batch.structures.append(
            StructureRecord(
                anchor_key=anchor_key,
                county_fips=county_fips,
                state_abbr=resolved_state,
                name=dam_name,
                address=address,
                lat=lat,
                lon=lon,
                occupancy_class=f"USACE NID Dam ({purp or 'Unclassified'})",
                category=category,
                source_anchor="usace_nid_dams",
            )
        )
        batch.signals.append(
            SignalRecord(
                signal_key=f"usace_nid:{nid_id}:distressed",
                anchor_key=anchor_key,
                source_id="usace_nid_dams",
                signal_type="nid_distressed_dam",
                weight=weight,
                summary=f"USACE NID Dam {nid_id}: condition={cond or 'N/A'}, purpose={purp or 'N/A'}"
                + (f", stream={river}" if river else ""),
                observed_at=observed,
                raw_metadata=json.dumps(
                    {
                        "nid_id": nid_id,
                        "condition": cond,
                        "operational_status": op,
                        "primary_purpose": purp,
                    }
                ),
            )
        )

    return batch

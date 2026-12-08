"""Municipal Closed Business Licenses vs. Commercial Parcels ETL.

Ingests municipal business-license exports (CSV/JSON/GeoJSON) containing both
active and closed/expired/revoked licenses, groups them by normalized commercial
address (or parcel ID), and emits leads strictly for locations that:
  1. Have at least one historical closed/expired/revoked business license, AND
  2. Have ZERO currently active business licenses at the same address/parcel.

When `footprint_sqft` is present on the record (or matched via a commercial parcel),
optional `min_sqft` filtering suppresses tiny home-occupation licenses.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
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

ACTIVE_STATUS_TOKENS = ("active", "open", "issued", "current", "valid", "renewed")
CLOSED_STATUS_TOKENS = ("closed", "expired", "revoked", "inactive", "terminated", "out of business", "cancelled", "canceled")


@dataclass(frozen=True)
class _LicenseRow:
    group_key: str
    license_id: str
    business_name: str
    address: str
    state_abbr: Optional[str]
    county_fips: Optional[str]
    lat: float
    lon: float
    is_active: bool
    closed_date: str
    status: str
    sqft: Optional[float]


def _normalize_addr_key(address: str, parcel: str) -> str:
    if parcel.strip():
        return "parcel:" + parcel.strip().upper()
    cleaned = re.sub(r"[^A-Z0-9]+", " ", (address or "").upper()).strip()
    return "addr:" + cleaned if cleaned else ""


def _parse_float(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _is_active_license(status: str, closed_date: str) -> bool:
    s = (status or "").strip().lower()
    if any(tok in s for tok in CLOSED_STATUS_TOKENS):
        return False
    if closed_date and closed_date.lower() not in ("null", "none", "nan"):
        return False
    if any(tok in s for tok in ACTIVE_STATUS_TOKENS):
        return True
    return False


def _iter_rows(path: Path) -> list[dict[str, Any]]:
    suffix = path.suffix.lower()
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


def ingest_closed_business_licenses(
    path: Path,
    min_sqft: Optional[float] = None,
) -> NormalizedBatch:
    """Ingest municipal business license records and emit locations with 0 active licenses."""
    groups: dict[str, list[_LicenseRow]] = {}
    for idx, row in enumerate(_iter_rows(path)):
        lat = _parse_float(row.get("lat") or row.get("latitude") or row.get("LAT"))
        lon = _parse_float(row.get("lon") or row.get("lng") or row.get("longitude") or row.get("LON"))
        if not valid_coords(lat, lon):
            continue
        assert lat is not None and lon is not None

        address = str(
            row.get("address")
            or row.get("street_address")
            or row.get("location_address")
            or row.get("ADDRESS")
            or ""
        ).strip()
        parcel = str(row.get("parcel") or row.get("parcel_id") or row.get("PARCEL") or "").strip()
        gkey = _normalize_addr_key(address, parcel)
        if not gkey:
            continue

        status = str(row.get("status") or row.get("license_status") or row.get("STATUS") or "").strip()
        closed_date = str(
            row.get("closed_date")
            or row.get("end_date")
            or row.get("expiration_date")
            or row.get("location_end_date")
            or ""
        ).strip()
        is_active = _is_active_license(status, closed_date)
        bname = str(
            row.get("business_name")
            or row.get("dba_name")
            or row.get("name")
            or address
            or f"Commercial Location {idx}"
        ).strip()
        lic_id = str(row.get("license_id") or row.get("certificate_number") or row.get("id") or idx).strip()
        state_abbr = str(row.get("state") or row.get("state_abbr") or "").strip().upper() or None
        county_fips = str(row.get("county_fips") or row.get("fips") or "").strip() or None
        sqft = _parse_float(row.get("footprint_sqft") or row.get("sqfeet") or row.get("sqft"))

        rec = _LicenseRow(
            group_key=gkey,
            license_id=lic_id,
            business_name=bname,
            address=address,
            state_abbr=state_abbr,
            county_fips=county_fips,
            lat=lat,
            lon=lon,
            is_active=is_active,
            closed_date=closed_date[:10] if len(closed_date) >= 10 else "",
            status=status or ("active" if is_active else "closed"),
            sqft=sqft,
        )
        groups.setdefault(gkey, []).append(rec)

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    batch = NormalizedBatch()

    for gkey, rows in sorted(groups.items()):
        # If ANY active business license exists at this address/parcel, it is occupied — skip!
        if any(r.is_active for r in rows):
            continue

        # Pick most recently closed license as representative
        rows_sorted = sorted(rows, key=lambda r: r.closed_date or "", reverse=True)
        rep = rows_sorted[0]
        if min_sqft is not None and rep.sqft is not None and rep.sqft < min_sqft:
            continue

        norm = normalize_county_fips(rep.county_fips, rep.state_abbr) or resolve_county_fips_by_coords(
            rep.lat, rep.lon, rep.state_abbr
        )
        if not norm:
            continue
        state_abbr, county_fips = norm

        anchor_key = f"closed_license:{rep.license_id}"
        observed = rep.closed_date or today
        summary = (
            f"0 active business licenses at address; {len(rows)} historical closed/expired "
            f"(latest: {rep.business_name}, status={rep.status})"
        )

        batch.structures.append(
            StructureRecord(
                anchor_key=anchor_key,
                county_fips=county_fips,
                state_abbr=state_abbr,
                name=rep.business_name,
                address=rep.address,
                lat=rep.lat,
                lon=rep.lon,
                footprint_sqft=rep.sqft,
                occupancy_class="Commercial (0 active licenses)",
                category="zombie_commercial",
                source_anchor="closed_business_licenses",
            )
        )
        batch.signals.append(
            SignalRecord(
                signal_key=f"closed_license:{rep.license_id}:lapsed",
                anchor_key=anchor_key,
                source_id="closed_business_licenses",
                signal_type="closed_business_license",
                weight=25,
                summary=summary,
                observed_at=observed,
                raw_metadata=json.dumps(
                    {
                        "group_key": gkey,
                        "closed_count": len(rows),
                        "latest_license_id": rep.license_id,
                        "latest_status": rep.status,
                    }
                ),
            )
        )

    return batch

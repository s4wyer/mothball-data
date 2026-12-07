"""SEC EDGAR Form ABS-EE ETL — CMBS properties with <= 5% physical occupancy."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Optional
import xml.etree.ElementTree as ET

from etl.counties import normalize_county_fips, valid_coords
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

SEC_EDGAR_SEARCH_URL = "https://efts.sec.gov/LATEST/search-index"
MAX_PHYSICAL_OCCUPANCY_PCT = 5.0


def _local_tag(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _child_text(elem: ET.Element, name: str) -> str:
    for child in elem:
        if _local_tag(child.tag) == name and child.text:
            return child.text.strip()
    return ""


def _to_float(raw: str) -> Optional[float]:
    if not raw:
        return None
    try:
        return float(raw)
    except ValueError:
        return None


def ingest_sec_abs_ee_xml(path: Path) -> NormalizedBatch:
    """Parse SEC Form ABS-EE EX-102 CMBS asset XML and filter occupancy <= 5%."""
    batch = NormalizedBatch()
    tree = ET.parse(path)
    root = tree.getroot()

    for asset in root.iter():
        if _local_tag(asset.tag) != "assets":
            continue

        asset_num = _child_text(asset, "assetNumber")
        prop_elem = None
        for child in asset:
            if _local_tag(child.tag) == "property":
                prop_elem = child
                break
        if prop_elem is None:
            continue

        # SEC ABS-EE reports physicalOccupancySecuritizationPercentage / mostRecentPhysicalOccupancyPercentage
        # either as 0.00-1.00 fraction or 0-100 percentage depending on filer; normalize safely.
        occ_raw = (
            _child_text(prop_elem, "mostRecentPhysicalOccupancyPercentage")
            or _child_text(prop_elem, "physicalOccupancySecuritizationPercentage")
        )
        occ_val = _to_float(occ_raw)
        if occ_val is None:
            continue
        occ_pct = occ_val * 100.0 if 0.0 <= occ_val <= 1.0 else occ_val
        if occ_pct > MAX_PHYSICAL_OCCUPANCY_PCT:
            continue

        norm = normalize_county_fips(
            _child_text(prop_elem, "countyFips"),
            _child_text(prop_elem, "propertyState"),
            _child_text(prop_elem, "countyCode"),
        )
        if not norm:
            continue
        state_abbr, county_fips = norm

        lat = _to_float(_child_text(prop_elem, "latitude"))
        lon = _to_float(_child_text(prop_elem, "longitude"))
        if not valid_coords(lat, lon):
            continue

        name = _child_text(prop_elem, "propertyName") or f"CMBS Property {asset_num}"
        address = _child_text(prop_elem, "propertyAddress")
        city = _child_text(prop_elem, "propertyCity")
        full_addr = ", ".join(p for p in (address, city, state_abbr) if p)
        prop_type = _child_text(prop_elem, "propertyTypeCode") or "Commercial"
        sqft = _to_float(_child_text(prop_elem, "netRentableSquareFeetNumber"))
        rep_date = _child_text(asset, "reportingPeriodEndDate") or "2025-01-01"

        anchor_key = f"sec_absee:{asset_num or name.lower().replace(' ', '_')}"
        batch.structures.append(
            StructureRecord(
                anchor_key=anchor_key,
                county_fips=county_fips,
                state_abbr=state_abbr,
                name=name,
                address=full_addr,
                lat=lat,
                lon=lon,
                footprint_sqft=sqft,
                occupancy_class=f"CMBS {prop_type}",
                category="zombie_commercial",
                source_anchor="sec_edgar_abs_ee",
            )
        )
        batch.signals.append(
            SignalRecord(
                signal_key=f"sec_absee:{asset_num}:{rep_date}",
                anchor_key=anchor_key,
                source_id="sec_edgar_abs_ee",
                signal_type="sec_abs_ee_low_occupancy",
                weight=45,
                summary=f"SEC Form ABS-EE CMBS disclosure: {occ_pct:.1f}% physical occupancy (period {rep_date})",
                observed_at=rep_date[:10],
                raw_metadata=json.dumps(
                    {
                        "asset_number": asset_num,
                        "occupancy_pct": round(occ_pct, 2),
                        "property_type": prop_type,
                    }
                ),
            )
        )

    return batch

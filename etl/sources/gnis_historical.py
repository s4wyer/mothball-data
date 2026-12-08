"""USGS GNIS Historical Features ETL (Populated Places, Post Offices, Military)."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import io
from pathlib import Path
import json
from typing import Optional
import zipfile

from etl.counties import (
    normalize_county_fips,
    normalize_state_abbr,
    resolve_county_fips_by_coords,
    resolve_county_fips_by_name,
    valid_coords,
)
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

GNIS_HISTORICAL_ZIP_URL = (
    "https://prd-tnm.s3.amazonaws.com/StagedProducts/GeographicNames/Topical/"
    "HistoricalFeatures_National_Text.zip"
)

ALLOWED_FEATURE_CLASSES = {"Populated Place", "Post Office", "Military"}


def _to_float(val: object) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _parse_gnis_date(raw: Optional[str], fallback: str) -> str:
    s = (raw or "").strip()
    if len(s) >= 10 and s[2] == "/" and s[5] == "/":
        mm, dd, yyyy = s[0:2], s[3:5], s[6:10]
        if mm.isdigit() and dd.isdigit() and yyyy.isdigit():
            return f"{yyyy}-{mm}-{dd}"
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    return fallback


def _iter_gnis_rows(path: Path) -> list[dict[str, str]]:
    suffix = path.suffix.lower()
    if suffix == ".zip":
        with zipfile.ZipFile(path, "r") as zf:
            members = [n for n in zf.namelist() if n.lower().endswith(".txt")]
            if not members:
                return []
            with zf.open(members[0], "r") as raw_f:
                text = io.TextIOWrapper(raw_f, encoding="utf-8-sig", newline="")
                return list(csv.DictReader(text, delimiter="|"))
    delim = "|" if suffix == ".txt" else ","
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f, delimiter=delim))


def ingest_gnis_historical(path: Path) -> NormalizedBatch:
    """Ingest USGS GNIS HistoricalFeatures bulk ZIP, pipe-delimited TXT, or CSV."""
    batch = NormalizedBatch()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    for row in _iter_gnis_rows(path):
        fclass = (row.get("feature_class") or row.get("FEATURE_CLASS") or "").strip()
        if fclass not in ALLOWED_FEATURE_CLASSES:
            continue

        lat = _to_float(row.get("prim_lat_dec") or row.get("PRIM_LAT_DEC") or row.get("lat"))
        lon = _to_float(row.get("prim_long_dec") or row.get("PRIM_LONG_DEC") or row.get("lon"))
        if not valid_coords(lat, lon):
            continue
        assert lat is not None and lon is not None

        st_num = (row.get("state_numeric") or row.get("STATE_NUMERIC") or "").strip()
        ct_num = (row.get("county_numeric") or row.get("COUNTY_NUMERIC") or "").strip()
        st_name = (row.get("state_name") or row.get("STATE_NAME") or "").strip()
        ct_name = (row.get("county_name") or row.get("COUNTY_NAME") or "").strip()
        st_abbr_hint = normalize_state_abbr(st_name)

        combined_fips = (
            f"{st_num.zfill(2)}{ct_num.zfill(3)}"
            if st_num.isdigit() and ct_num.isdigit()
            else None
        )
        norm = (
            normalize_county_fips(combined_fips, st_abbr_hint, ct_num or None)
            or resolve_county_fips_by_name(st_abbr_hint, ct_name)
            or resolve_county_fips_by_coords(lat, lon, st_abbr_hint)
        )
        if not norm:
            continue
        state_abbr, county_fips = norm

        fid = (row.get("feature_id") or row.get("FEATURE_ID") or "").strip()
        if not fid:
            continue
        name = (row.get("feature_name") or row.get("FEATURE_NAME") or f"GNIS Historical {fid}").strip()
        map_name = (row.get("map_name") or row.get("MAP_NAME") or "").strip()
        observed = _parse_gnis_date(
            row.get("date_edited") or row.get("DATE_EDITED"),
            _parse_gnis_date(row.get("date_created") or row.get("DATE_CREATED"), today),
        )
        category = "military" if fclass == "Military" else "ghost_town"
        anchor_key = f"gnis_hist:{fid}"
        address = ", ".join(p for p in (ct_name, state_abbr) if p)

        batch.structures.append(
            StructureRecord(
                anchor_key=anchor_key,
                county_fips=county_fips,
                state_abbr=state_abbr,
                name=name,
                address=address,
                lat=lat,
                lon=lon,
                occupancy_class=f"GNIS {fclass} (historical)",
                category=category,
                source_anchor="gnis_historical",
            )
        )
        batch.signals.append(
            SignalRecord(
                signal_key=f"gnis_hist:{fid}:historical",
                anchor_key=anchor_key,
                source_id="gnis_historical",
                signal_type="gnis_historical_place",
                weight=25,
                summary=f"USGS GNIS Historical {fclass} (Feature {fid}"
                + (f", USGS quad {map_name}" if map_name else "")
                + ")",
                observed_at=observed,
                raw_metadata=json.dumps(
                    {
                        "feature_id": fid,
                        "feature_class": fclass,
                        "map_name": map_name,
                    }
                ),
            )
        )

    return batch

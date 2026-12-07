"""EIA Form 860 ETL — Retired Power Plants."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Optional

from etl.counties import normalize_county_fips, resolve_county_fips_by_name, valid_coords
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord

EIA_860_URL = "https://www.eia.gov/electricity/data/eia860/"


def _to_float(val: object) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def ingest_eia860_csv(path: Path) -> NormalizedBatch:
    """Ingest normalized EIA Form 860 retired generator/plant CSV."""
    batch = NormalizedBatch()
    seen_plants: set[str] = set()

    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            status = str(row.get("Status") or row.get("STATUS") or "").strip().upper()
            if status not in ("RE", "RETIRED", "OS", "OUT OF SERVICE"):
                continue

            state_val = row.get("State") or row.get("STATE")
            norm = normalize_county_fips(
                row.get("County FIPS") or row.get("COUNTY_FIPS") or row.get("FIPS"),
                state_val,
                row.get("County Code"),
            ) or resolve_county_fips_by_name(state_val, row.get("County") or row.get("COUNTY"))
            if not norm:
                continue
            state_abbr, county_fips = norm

            lat = _to_float(row.get("Latitude") or row.get("LATITUDE"))
            lon = _to_float(row.get("Longitude") or row.get("LONGITUDE"))
            if not valid_coords(lat, lon):
                continue

            plant_code = str(row.get("Plant Code") or row.get("PLANT_CODE") or "").strip()
            if not plant_code:
                continue
            anchor_key = f"eia860:{plant_code}"
            plant_name = str(row.get("Plant Name") or row.get("PLANT_NAME") or f"Retired Plant {plant_code}").strip()
            address = str(row.get("Street Address") or row.get("ADDRESS") or "").strip()
            retire_year = str(row.get("Retirement Year") or row.get("RETIREMENT_YEAR") or "unknown").strip()
            fuel = str(row.get("Energy Source 1") or row.get("FUEL") or "").strip()
            mw = _to_float(row.get("Nameplate Capacity (MW)") or row.get("MW"))

            if anchor_key not in seen_plants:
                seen_plants.add(anchor_key)
                batch.structures.append(
                    StructureRecord(
                        anchor_key=anchor_key,
                        county_fips=county_fips,
                        state_abbr=state_abbr,
                        name=plant_name,
                        address=address,
                        lat=lat,
                        lon=lon,
                        occupancy_class="Power Plant",
                        category="industrial",
                        source_anchor="eia_form_860",
                    )
                )

            gen_id = str(row.get("Generator ID") or "1").strip()
            observed = f"{retire_year}-01-01" if retire_year.isdigit() and len(retire_year) == 4 else "2020-01-01"
            summary = f"EIA Form 860 retired power plant unit {gen_id} (retired {retire_year}, fuel={fuel or 'N/A'})"
            batch.signals.append(
                SignalRecord(
                    signal_key=f"eia860:{plant_code}:{gen_id}",
                    anchor_key=anchor_key,
                    source_id="eia_form_860",
                    signal_type="regulatory_death_certificate",
                    weight=50,
                    summary=summary,
                    observed_at=observed,
                    raw_metadata=json.dumps(
                        {"plant_code": plant_code, "generator_id": gen_id, "fuel": fuel, "mw": mw, "status": status}
                    ),
                )
            )

    return batch

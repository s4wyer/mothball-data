"""US State FIPS mappings and County FIPS validation utilities."""

from __future__ import annotations

from pathlib import Path
from typing import Optional

STATE_FIPS_TO_ABBR: dict[str, str] = {
    "01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA",
    "08": "CO", "09": "CT", "10": "DE", "11": "DC", "12": "FL",
    "13": "GA", "15": "HI", "16": "ID", "17": "IL", "18": "IN",
    "19": "IA", "20": "KS", "21": "KY", "22": "LA", "23": "ME",
    "24": "MD", "25": "MA", "26": "MI", "27": "MN", "28": "MS",
    "29": "MO", "30": "MT", "31": "NE", "32": "NV", "33": "NH",
    "34": "NJ", "35": "NM", "36": "NY", "37": "NC", "38": "ND",
    "39": "OH", "40": "OK", "41": "OR", "42": "PA", "44": "RI",
    "45": "SC", "46": "SD", "47": "TN", "48": "TX", "49": "UT",
    "50": "VT", "51": "VA", "53": "WA", "54": "WV", "55": "WI",
    "56": "WY", "72": "PR",
}

ABBR_TO_STATE_FIPS: dict[str, str] = {v: k for k, v in STATE_FIPS_TO_ABBR.items()}

ABBR_TO_STATE_NAME: dict[str, str] = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas",
    "CA": "California", "CO": "Colorado", "CT": "Connecticut", "DE": "Delaware",
    "DC": "District of Columbia", "FL": "Florida", "GA": "Georgia", "HI": "Hawaii",
    "ID": "Idaho", "IL": "Illinois", "IN": "Indiana", "IA": "Iowa",
    "KS": "Kansas", "KY": "Kentucky", "LA": "Louisiana", "ME": "Maine",
    "MD": "Maryland", "MA": "Massachusetts", "MI": "Michigan", "MN": "Minnesota",
    "MS": "Mississippi", "MO": "Missouri", "MT": "Montana", "NE": "Nebraska",
    "NV": "Nevada", "NH": "New Hampshire", "NJ": "New Jersey", "NM": "New Mexico",
    "NY": "New York", "NC": "North Carolina", "ND": "North Dakota", "OH": "Ohio",
    "OK": "Oklahoma", "OR": "Oregon", "PA": "Pennsylvania", "RI": "Rhode Island",
    "SC": "South Carolina", "SD": "South Dakota", "TN": "Tennessee", "TX": "Texas",
    "UT": "Utah", "VT": "Vermont", "VA": "Virginia", "WA": "Washington",
    "WV": "West Virginia", "WI": "Wisconsin", "WY": "Wyoming", "PR": "Puerto Rico",
}

ABBR_TO_STATE_SLUG: dict[str, str] = {
    abbr: name.lower().replace(" ", "-") for abbr, name in ABBR_TO_STATE_NAME.items()
}

STATE_NAME_TO_ABBR: dict[str, str] = {
    name.upper(): abbr for abbr, name in ABBR_TO_STATE_NAME.items()
}


def normalize_state_abbr(raw: Optional[str]) -> Optional[str]:
    """Normalize a state abbreviation or full state name to 2-letter uppercase abbreviation."""
    if not raw:
        return None
    s = str(raw).strip().upper()
    if len(s) == 2 and s in ABBR_TO_STATE_FIPS:
        return s
    return STATE_NAME_TO_ABBR.get(s)


def normalize_county_fips(
    raw_fips: Optional[str],
    state_abbr: Optional[str] = None,
    county_code: Optional[str] = None,
) -> Optional[tuple[str, str]]:
    """Return canonical (state_abbr, 5-digit county_fips) or None if invalid."""
    if raw_fips:
        digits = "".join(ch for ch in str(raw_fips).strip() if ch.isdigit())
        if len(digits) == 4:
            digits = "0" + digits
        if len(digits) == 5:
            st_fips = digits[:2]
            abbr = STATE_FIPS_TO_ABBR.get(st_fips)
            if abbr:
                return abbr, digits

    if state_abbr and county_code:
        abbr = state_abbr.strip().upper()
        st_fips = ABBR_TO_STATE_FIPS.get(abbr)
        c_digits = "".join(ch for ch in str(county_code).strip() if ch.isdigit())
        if st_fips and c_digits:
            if len(c_digits) <= 3:
                return abbr, f"{st_fips}{c_digits.zfill(3)}"
            if len(c_digits) == 5 and c_digits.startswith(st_fips):
                return abbr, c_digits

    return None


def valid_coords(lat: Optional[float], lon: Optional[float]) -> bool:
    if lat is None or lon is None:
        return False
    return -90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0 and not (lat == 0.0 and lon == 0.0)


def pack_filename(state_abbr: str, county_fips: str) -> str:
    """Format canonical pack name: {STATE}_{COUNTY3}.db.zst (e.g. MI_163.db.zst)."""
    county_part = county_fips[2:] if len(county_fips) == 5 else county_fips.zfill(3)
    return f"{state_abbr.upper()}_{county_part}.db.zst"


def release_shard_for_state(state_abbr: str) -> str:
    """Partition states into 5 balanced release shards (each <= 855 counties, safely under GitHub's 1,000-asset release cap)."""
    st = state_abbr.strip().upper()
    if st <= "GA":
        return "part1"
    if st <= "MN":
        return "part2"
    if st <= "NY":
        return "part3"
    if st <= "TN":
        return "part4"
    return "part5"


_COUNTY_NAME_LOOKUP: Optional[dict[tuple[str, str], str]] = None


def _clean_county_name(name: str) -> str:
    s = name.strip().upper()
    for suffix in (
        " COUNTY",
        " PARISH",
        " BOROUGH",
        " CENSUS AREA",
        " MUNICIPALITY",
        " CITY AND BOROUGH",
        " CITY",
    ):
        if s.endswith(suffix):
            s = s[: -len(suffix)].strip()
    return "".join(ch for ch in s if ch.isalnum() or ch == " ").strip()


def resolve_county_fips_by_name(state_abbr: Optional[str], county_name: Optional[str]) -> Optional[tuple[str, str]]:
    """Resolve (state_abbr, county_name) -> (state_abbr, 5-digit FIPS) using the shared Census TSV."""
    global _COUNTY_NAME_LOOKUP
    if not state_abbr or not county_name:
        return None
    st = state_abbr.strip().upper()
    if st not in ABBR_TO_STATE_FIPS:
        return None

    if _COUNTY_NAME_LOOKUP is None:
        _COUNTY_NAME_LOOKUP = {}
        candidates = (
            Path(__file__).resolve().parent / "data" / "us_counties.tsv",
            Path(__file__).resolve().parents[2] / "crates" / "mothball-core" / "data" / "us_counties.tsv",
        )
        tsv = next((p for p in candidates if p.is_file()), None)
        if tsv is not None:
            for line in tsv.read_text(encoding="utf-8").splitlines():
                parts = line.split("\t")
                if len(parts) >= 3:
                    fips, abbr, cname = parts[0], parts[1].upper(), parts[2]
                    _COUNTY_NAME_LOOKUP[(abbr, _clean_county_name(cname))] = fips
                    _COUNTY_NAME_LOOKUP[(abbr, cname.strip().upper())] = fips

    key_exact = (st, county_name.strip().upper())
    key_clean = (st, _clean_county_name(county_name))
    fips = _COUNTY_NAME_LOOKUP.get(key_exact) or _COUNTY_NAME_LOOKUP.get(key_clean)
    if fips:
        return st, fips
    return None


_COUNTY_BOXES: Optional[list[tuple[str, str, float, float, float, float]]] = None


def _load_county_boxes() -> list[tuple[str, str, float, float, float, float]]:
    global _COUNTY_BOXES
    if _COUNTY_BOXES is not None:
        return _COUNTY_BOXES
    boxes: list[tuple[str, str, float, float, float, float]] = []
    candidates = (
        Path(__file__).resolve().parent / "data" / "us_counties.tsv",
        Path(__file__).resolve().parents[2] / "crates" / "mothball-core" / "data" / "us_counties.tsv",
    )
    tsv = next((p for p in candidates if p.is_file()), None)
    if tsv is not None:
        for line in tsv.read_text(encoding="utf-8").splitlines():
            parts = line.split("\t")
            if len(parts) >= 7:
                try:
                    boxes.append(
                        (
                            parts[0].strip(),
                            parts[1].strip().upper(),
                            float(parts[3]),
                            float(parts[4]),
                            float(parts[5]),
                            float(parts[6]),
                        )
                    )
                except ValueError:
                    continue
    _COUNTY_BOXES = boxes
    return boxes


def resolve_county_fips_by_coords(
    lat: Optional[float],
    lon: Optional[float],
    state_abbr: Optional[str] = None,
) -> Optional[tuple[str, str]]:
    """Resolve (lat, lon) -> (state_abbr, 5-digit FIPS) using Census county bounding boxes."""
    if not valid_coords(lat, lon):
        return None
    assert lat is not None and lon is not None
    st_filter = state_abbr.strip().upper() if state_abbr and state_abbr.strip() else None
    if st_filter and st_filter not in ABBR_TO_STATE_FIPS:
        st_filter = None

    best: Optional[tuple[float, str, str]] = None
    for fips, abbr, min_lat, max_lat, min_lon, max_lon in _load_county_boxes():
        if st_filter and abbr != st_filter:
            continue
        if min_lat <= lat <= max_lat and min_lon <= lon <= max_lon:
            c_lat = 0.5 * (min_lat + max_lat)
            c_lon = 0.5 * (min_lon + max_lon)
            dist2 = (lat - c_lat) ** 2 + (lon - c_lon) ** 2
            if best is None or dist2 < best[0]:
                best = (dist2, abbr, fips)
    if best is not None:
        return best[1], best[2]
    return None

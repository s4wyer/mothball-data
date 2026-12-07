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

"""Slice normalized federal records by State/County FIPS into zstd SQLite packs."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
from typing import Iterable, Optional

from etl.counties import pack_filename
from etl.schema import NormalizedBatch, SignalRecord, StructureRecord, init_pack_db

try:
    from compression import zstd as stdlib_zstd  # type: ignore[import-not-found]
except ImportError:  # Python < 3.14
    stdlib_zstd = None

try:
    import zstandard as zstd  # type: ignore
except ImportError:  # pragma: no cover - fallback to stdlib or system zstd binary
    zstd = None


@dataclass(frozen=True)
class BuiltPack:
    state_abbr: str
    county_fips: str
    filename: str
    path: Path
    size_bytes: int
    sha256: str
    structure_count: int
    signal_count: int
    built_at: str


def _compress_zstd(src_db: Path, dst_zst: Path, level: int = 10) -> None:
    dst_zst.parent.mkdir(parents=True, exist_ok=True)
    if stdlib_zstd is not None:
        with src_db.open("rb") as fin, stdlib_zstd.open(dst_zst, "wb", level=level) as fout:
            shutil.copyfileobj(fin, fout)
        return

    if zstd is not None:
        cctx = zstd.ZstdCompressor(level=level)
        with src_db.open("rb") as fin, dst_zst.open("wb") as fout:
            cctx.copy_stream(fin, fout)
        return

    zstd_bin = shutil.which("zstd")
    if not zstd_bin:
        raise RuntimeError(
            "No zstd compressor available. Install 'zstandard' (pip install zstandard), "
            "install the 'zstd' CLI binary (e.g. winget install facebook.zstd), or use Python 3.14+."
        )
    subprocess.run(
        [zstd_bin, f"-{level}", "-f", "-q", str(src_db), "-o", str(dst_zst)],
        check=True,
    )


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def slice_to_county_packs(
    batch: NormalizedBatch,
    packs_dir: Path,
    version: str,
    allowed_states: Optional[Iterable[str]] = None,
    compression_level: int = 10,
) -> list[BuiltPack]:
    """Group structures & signals by county FIPS and emit {STATE}_{FIPS}.db.zst."""
    state_filter = (
        {s.strip().upper() for s in allowed_states if s.strip()}
        if allowed_states
        else None
    )

    by_county_structures: dict[tuple[str, str], dict[str, StructureRecord]] = defaultdict(dict)
    anchor_to_county: dict[str, tuple[str, str]] = {}

    for st in batch.structures:
        if state_filter and st.state_abbr.upper() not in state_filter:
            continue
        key = (st.state_abbr.upper(), st.county_fips)
        by_county_structures[key][st.anchor_key] = st
        anchor_to_county[st.anchor_key] = key

    by_county_signals: dict[tuple[str, str], dict[str, SignalRecord]] = defaultdict(dict)
    for sig in batch.signals:
        county_key = anchor_to_county.get(sig.anchor_key)
        if county_key is None:
            continue
        by_county_signals[county_key][sig.signal_key] = sig

    packs_dir.mkdir(parents=True, exist_ok=True)
    built_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    built: list[BuiltPack] = []

    with tempfile.TemporaryDirectory(prefix="mothball_slice_") as tmp_str:
        tmp_dir = Path(tmp_str)
        for (state_abbr, county_fips) in sorted(by_county_structures.keys()):
            structures = list(by_county_structures[(state_abbr, county_fips)].values())
            signals = list(by_county_signals.get((state_abbr, county_fips), {}).values())
            if not structures:
                continue

            fname = pack_filename(state_abbr, county_fips)
            raw_db = tmp_dir / f"{state_abbr}_{county_fips}.db"
            if raw_db.exists():
                raw_db.unlink()

            conn = sqlite3.connect(raw_db)
            try:
                init_pack_db(conn)
                conn.executemany(
                    "INSERT OR REPLACE INTO pack_meta (key, value) VALUES (?, ?)",
                    [
                        ("schema_version", "1"),
                        ("version", version),
                        ("state_abbr", state_abbr),
                        ("county_fips", county_fips),
                        ("built_at", built_at),
                    ],
                )
                conn.executemany(
                    """
                    INSERT OR REPLACE INTO structures (
                        anchor_key, county_fips, state_abbr, name, address,
                        lat, lon, footprint_sqft, occupancy_class, category,
                        source_anchor, polygon_geojson
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            s.anchor_key,
                            s.county_fips,
                            s.state_abbr,
                            s.name,
                            s.address,
                            s.lat,
                            s.lon,
                            s.footprint_sqft,
                            s.occupancy_class,
                            s.category,
                            s.source_anchor,
                            s.polygon_geojson,
                        )
                        for s in structures
                    ],
                )
                conn.executemany(
                    """
                    INSERT OR REPLACE INTO signals (
                        signal_key, anchor_key, source_id, signal_type, weight,
                        is_kill_signal, kill_status, summary, observed_at, raw_metadata
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            g.signal_key,
                            g.anchor_key,
                            g.source_id,
                            g.signal_type,
                            g.weight,
                            1 if g.is_kill_signal else 0,
                            g.kill_status,
                            g.summary,
                            g.observed_at,
                            g.raw_metadata,
                        )
                        for g in signals
                    ],
                )
                conn.commit()
            finally:
                conn.close()

            dst_path = packs_dir / fname
            _compress_zstd(raw_db, dst_path, level=compression_level)
            digest = sha256_file(dst_path)
            size_bytes = dst_path.stat().st_size
            built.append(
                BuiltPack(
                    state_abbr=state_abbr,
                    county_fips=county_fips,
                    filename=fname,
                    path=dst_path,
                    size_bytes=size_bytes,
                    sha256=digest,
                    structure_count=len(structures),
                    signal_count=len(signals),
                    built_at=built_at,
                )
            )

    return built

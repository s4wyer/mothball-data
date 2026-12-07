"""Normalized pack schema shared between mothball-data ETL and mothballd syncer."""

from __future__ import annotations

from dataclasses import dataclass, field
import sqlite3
from typing import Optional


PACK_SCHEMA_SQL = """
PRAGMA journal_mode = OFF;
PRAGMA synchronous = OFF;
PRAGMA locking_mode = EXCLUSIVE;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -16000;

CREATE TABLE IF NOT EXISTS pack_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS structures (
    anchor_key TEXT PRIMARY KEY,
    county_fips TEXT NOT NULL,
    state_abbr TEXT NOT NULL,
    name TEXT NOT NULL,
    address TEXT NOT NULL DEFAULT '',
    lat REAL NOT NULL,
    lon REAL NOT NULL,
    footprint_sqft REAL,
    occupancy_class TEXT NOT NULL DEFAULT '',
    category TEXT NOT NULL,
    source_anchor TEXT NOT NULL,
    polygon_geojson TEXT
);

CREATE TABLE IF NOT EXISTS signals (
    signal_key TEXT PRIMARY KEY,
    anchor_key TEXT NOT NULL,
    source_id TEXT NOT NULL,
    signal_type TEXT NOT NULL,
    weight INTEGER NOT NULL,
    is_kill_signal INTEGER NOT NULL DEFAULT 0,
    kill_status TEXT,
    summary TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    raw_metadata TEXT NOT NULL DEFAULT '{}',
    FOREIGN KEY (anchor_key) REFERENCES structures(anchor_key)
);

CREATE INDEX IF NOT EXISTS idx_structures_fips ON structures(county_fips);
CREATE INDEX IF NOT EXISTS idx_signals_anchor ON signals(anchor_key);
"""


@dataclass(frozen=True)
class StructureRecord:
    """Canonical physical structure anchor in a county pack."""

    anchor_key: str
    county_fips: str
    state_abbr: str
    name: str
    address: str
    lat: float
    lon: float
    category: str
    source_anchor: str
    footprint_sqft: Optional[float] = None
    occupancy_class: str = ""
    polygon_geojson: Optional[str] = None


@dataclass(frozen=True)
class SignalRecord:
    """Evidence signal attached to a structure anchor."""

    signal_key: str
    anchor_key: str
    source_id: str
    signal_type: str
    weight: int
    summary: str
    observed_at: str
    is_kill_signal: bool = False
    kill_status: Optional[str] = None
    raw_metadata: str = "{}"


@dataclass
class NormalizedBatch:
    structures: list[StructureRecord] = field(default_factory=list)
    signals: list[SignalRecord] = field(default_factory=list)

    def extend(self, other: "NormalizedBatch") -> None:
        self.structures.extend(other.structures)
        self.signals.extend(other.signals)


def init_pack_db(conn: sqlite3.Connection) -> None:
    """Initialize a fresh SQLite county pack database."""
    conn.executescript(PACK_SCHEMA_SQL)

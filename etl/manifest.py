"""Manifest generator for Mothball static county packs."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Optional, Sequence
import tomllib

from etl.counties import release_shard_for_state
from etl.slicer import BuiltPack, sha256_file


def discover_plugin_entries(plugins_dir: Path, raw_base_url: str) -> list[dict]:
    """Index Luau plugins under plugins/<id>/{manifest.toml,provider.luau} with SHA-256 digests."""
    if not plugins_dir.is_dir():
        return []
    raw_base = raw_base_url.rstrip("/")
    entries: list[dict] = []
    for sub in sorted(p for p in plugins_dir.iterdir() if p.is_dir()):
        m_path = sub / "manifest.toml"
        s_path = sub / "provider.luau"
        if not (m_path.is_file() and s_path.is_file()):
            continue
        meta = tomllib.loads(m_path.read_text(encoding="utf-8"))
        pid = str(meta.get("id") or sub.name)
        version = str(meta.get("version") or "1.0.0")
        entries.append(
            {
                "id": pid,
                "version": version,
                "manifest_url": f"{raw_base}/plugins/{sub.name}/manifest.toml",
                "source_url": f"{raw_base}/plugins/{sub.name}/provider.luau",
                "manifest_sha256": sha256_file(m_path),
                "source_sha256": sha256_file(s_path),
            }
        )
    return entries


def build_manifest(
    packs: Sequence[BuiltPack],
    base_url: str,
    version: str,
    scrapers_url: str,
    plugins_dir: Optional[Path] = None,
    plugins_raw_base_url: Optional[str] = None,
    shard_releases: bool = False,
) -> dict:
    """Create manifest.json matching Mothball's Rust Manifest schema."""
    base = base_url.rstrip("/")
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    entries = []
    for p in sorted(packs, key=lambda x: x.county_fips):
        pack_url = (
            f"{base}-{release_shard_for_state(p.state_abbr)}/{p.filename}"
            if shard_releases
            else f"{base}/{p.filename}"
        )
        entries.append(
            {
                "county_fips": p.county_fips,
                "state_abbr": p.state_abbr,
                "filename": p.filename,
                "url": pack_url,
                "sha256": p.sha256,
                "size_bytes": p.size_bytes,
                "structure_count": p.structure_count,
                "signal_count": p.signal_count,
                "updated_at": p.built_at,
            }
        )

    raw_base = plugins_raw_base_url or scrapers_url.rsplit("/", 1)[0]
    p_dir = plugins_dir or (Path(__file__).resolve().parents[1] / "plugins")
    plugin_entries = discover_plugin_entries(p_dir, raw_base)

    return {
        "schema_version": 1,
        "version": version,
        "generated_at": generated_at,
        "scrapers_url": scrapers_url,
        "packs": entries,
        "plugins": plugin_entries,
    }


def write_manifest(manifest: dict, out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(manifest, indent=2, sort_keys=False) + "\n", encoding="utf-8")

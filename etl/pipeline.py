"""CLI runner for the Mothball static federal dataset ETL pipeline."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import shutil
from typing import Optional

from etl.counties import release_shard_for_state
from etl.fetchers import fetch_all_live_sources
from etl.manifest import build_manifest, write_manifest
from etl.schema import NormalizedBatch
from etl.slicer import BuiltPack, slice_to_county_packs
from etl.sources.cinema_treasures import ingest_cinema_treasures
from etl.sources.closed_business_licenses import ingest_closed_business_licenses
from etl.sources.cms_pos import ingest_cms_pos_csv
from etl.sources.eia_860 import ingest_eia860_csv
from etl.sources.epa_brownfields import ingest_epa_brownfields
from etl.sources.fema_structures import ingest_fema_paths
from etl.sources.gnis_historical import ingest_gnis_historical
from etl.sources.hifld_prisons import ingest_hifld_prisons
from etl.sources.msha_mines import ingest_msha_mines
from etl.sources.nces_ccd import ingest_nces_ccd
from etl.sources.overture_fsq_closed import ingest_overture_fsq_paths
from etl.sources.rail_corridor_join import build_orphaned_rail_signals
from etl.sources.sec_abs_ee import ingest_sec_abs_ee_xml
from etl.sources.stb_rail import ingest_stb_rail
from etl.sources.usace_fuds import ingest_usace_fuds
from etl.sources.usace_nid import ingest_usace_nid
from etl.sources.wikidata_closed import ingest_wikidata_closed

logger = logging.getLogger("mothball.etl")


SOURCE_SUBDIRS = (
    "fema",
    "eia_860",
    "cms_pos",
    "usace_fuds",
    "epa_brownfields",
    "sec_abs_ee",
    "nces_ccd",
    "stb_rail",
    "overture_fsq_closed",
    "wikidata_closed",
    "cinema_treasures",
    "closed_business_licenses",
    "gnis_historical",
    "msha_mines",
    "hifld_prisons",
    "usace_nid",
)


def has_source_inputs(work_dir: Path) -> bool:
    """Return True if work_dir already contains at least one source input file."""
    for sub in SOURCE_SUBDIRS:
        d = work_dir / sub
        if d.is_dir() and any(p.is_file() for p in d.iterdir()):
            return True
    return False


def seed_sample_sources(work_dir: Path) -> bool:
    """Populate work_dir with realistic multi-county Tier 1 sample inputs if empty.

    Never overwrites existing files. Returns True if sample files were written.
    """
    if has_source_inputs(work_dir):
        return False

    (work_dir / "fema").mkdir(parents=True, exist_ok=True)
    (work_dir / "fema" / "sample_fema.geojson").write_text(
        json.dumps(
            {
                "type": "FeatureCollection",
                "features": [
                    {
                        "type": "Feature",
                        "geometry": {"type": "Point", "coordinates": [-79.9612, 40.4281]},
                        "properties": {
                            "BUILD_ID": "PA-1001",
                            "FIPS": "42003",
                            "OCC_CLS": "Industrial",
                            "PRIM_OCC": "Factory",
                            "SQFEET": 195000,
                            "PROP_ADDR": "2400 E Carson St, Pittsburgh, PA",
                            "NAME": "South Side Rolling Mill",
                        },
                    },
                    {
                        "type": "Feature",
                        "geometry": {"type": "Point", "coordinates": [-83.0285, 42.3752]},
                        "properties": {
                            "BUILD_ID": "MI-2001",
                            "FIPS": "26163",
                            "OCC_CLS": "Industrial",
                            "PRIM_OCC": "Manufacturing",
                            "SQFEET": 320000,
                            "PROP_ADDR": "1580 E Grand Blvd, Detroit, MI",
                            "NAME": "East Grand Stamping Plant",
                        },
                    },
                    {
                        "type": "Feature",
                        "geometry": {"type": "Point", "coordinates": [-87.6512, 41.8421]},
                        "properties": {
                            "BUILD_ID": "IL-3001",
                            "FIPS": "17031",
                            "OCC_CLS": "Industrial",
                            "PRIM_OCC": "Warehouse",
                            "SQFEET": 140000,
                            "PROP_ADDR": "2600 S Damen Ave, Chicago, IL",
                            "NAME": "South Branch Cold Storage",
                        },
                    },
                ],
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    (work_dir / "eia_860").mkdir(parents=True, exist_ok=True)
    (work_dir / "eia_860" / "sample_eia860.csv").write_text(
        "Plant Code,Plant Name,Street Address,State,County FIPS,Latitude,Longitude,Generator ID,Status,Retirement Year,Energy Source 1,Nameplate Capacity (MW)\n"
        "5501,Brunot Island Retired Unit,1000 River Rd,PA,42003,40.4648,-80.0432,G1,RE,2015,BIT,153.1\n"
        "5509,Conners Creek Generating Station,200 Lycaste St,MI,26163,42.3618,-82.9592,G4,RE,2017,NG,180.0\n",
        encoding="utf-8",
    )

    (work_dir / "cms_pos").mkdir(parents=True, exist_ok=True)
    (work_dir / "cms_pos" / "sample_cms_pos.csv").write_text(
        "PRVDR_NUM,FAC_NAME,ST_ADR,CITY_NAME,STATE_CD,FIPS_CNTY_CD,LATITUDE,LONGITUDE,PGM_TRMNTN_CD,TRMNTN_EXPRTN_DT,PRVDR_CTGRY_CD\n"
        "390099,Monongahela Valley Annex,500 Hospital Dr,Pittsburgh,PA,003,40.4312,-79.9421,01,20190815,01\n"
        "240088,Harborview Psychiatric Pavilion,1400 Eastern Ave,Baltimore,MD,510,39.2865,-76.5974,01,20210301,04\n",
        encoding="utf-8",
    )

    (work_dir / "usace_fuds").mkdir(parents=True, exist_ok=True)
    (work_dir / "usace_fuds" / "sample_fuds.csv").write_text(
        "FUDS_PROP_NUM,PROPERTY_NAME,CITY,STATE,COUNTY_FIPS,LATITUDE,LONGITUDE,ELIGIBILITY,LAST_UPDATED\n"
        "C03PA0042,Neville Island Ordnance Annex,Pittsburgh,PA,42003,40.5061,-80.1291,Eligible,2023-05-01\n",
        encoding="utf-8",
    )

    (work_dir / "epa_brownfields").mkdir(parents=True, exist_ok=True)
    (work_dir / "epa_brownfields" / "sample_epa.csv").write_text(
        "REGISTRY_ID,PGM_SYS_ACRNM,PRIMARY_NAME,LOCATION_ADDRESS,STATE_CODE,COUNTY_FIPS,LATITUDE83,LONGITUDE83,UPDATE_DATE\n"
        "110000334455,SEMS,Allegheny River Slag Works,200 Riverfront Way,PA,42003,40.4811,-79.9602,2024-02-10\n"
        "110000998877,ACRES,Cuyahoga Flats Foundry,1840 Scranton Rd,OH,39035,41.4872,-81.6981,2024-07-19\n",
        encoding="utf-8",
    )

    (work_dir / "sec_abs_ee").mkdir(parents=True, exist_ok=True)
    (work_dir / "sec_abs_ee" / "sample_cmbs_ex102.xml").write_text(
        """<?xml version="1.0" encoding="UTF-8"?>
<assetData xmlns="http://www.sec.gov/edgar/document/absee/cmbs/assetdata">
  <assets>
    <assetNumber>CMBS-8810</assetNumber>
    <reportingPeriodEndDate>2026-10-31</reportingPeriodEndDate>
    <property>
      <propertyName>Gateway West Office Tower</propertyName>
      <propertyAddress>625 Liberty Ave</propertyAddress>
      <propertyCity>Pittsburgh</propertyCity>
      <propertyState>PA</propertyState>
      <countyFips>42003</countyFips>
      <latitude>40.4418</latitude>
      <longitude>-80.0011</longitude>
      <propertyTypeCode>OF</propertyTypeCode>
      <netRentableSquareFeetNumber>210000</netRentableSquareFeetNumber>
      <mostRecentPhysicalOccupancyPercentage>0.03</mostRecentPhysicalOccupancyPercentage>
    </property>
  </assets>
</assetData>
""",
        encoding="utf-8",
    )

    (work_dir / "nces_ccd").mkdir(parents=True, exist_ok=True)
    (work_dir / "nces_ccd" / "sample_nces_ccd.csv").write_text(
        "NCESSCH,SCH_NAME,LSTREET1,LCITY,LSTATE,CONUM,LATCOD,LONCOD,SY_STATUS,SURVYEAR\n"
        "261200004812,Cass Technical Annex,2421 Second Ave,Detroit,MI,26163,42.3401,-83.0612,2,2022\n",
        encoding="utf-8",
    )
    logger.info("Seeded sample Tier 1 federal fixtures into %s", work_dir)
    return True


def ingest_directory(work_dir: Path) -> NormalizedBatch:
    """Ingest all Tier 1 federal source files located in structured subdirs of work_dir."""
    batch = NormalizedBatch()

    fema_structures = []
    fema_dir = work_dir / "fema"
    if fema_dir.is_dir():
        fema_paths = sorted(
            p for p in fema_dir.iterdir() if p.suffix.lower() in (".geojson", ".json", ".csv")
        )
        if fema_paths:
            res = ingest_fema_paths(fema_paths)
            logger.info("FEMA USA Structures: %d structures", len(res.structures))
            fema_structures = list(res.structures)
            batch.extend(res)

    eia_dir = work_dir / "eia_860"
    if eia_dir.is_dir():
        for p in sorted(eia_dir.glob("*.csv")):
            res = ingest_eia860_csv(p)
            logger.info("EIA Form 860 (%s): %d structures, %d signals", p.name, len(res.structures), len(res.signals))
            batch.extend(res)

    cms_dir = work_dir / "cms_pos"
    if cms_dir.is_dir():
        for p in sorted(cms_dir.glob("*.csv")):
            res = ingest_cms_pos_csv(p)
            logger.info("CMS POS (%s): %d structures, %d signals", p.name, len(res.structures), len(res.signals))
            batch.extend(res)

    fuds_dir = work_dir / "usace_fuds"
    if fuds_dir.is_dir():
        for p in sorted(fuds_dir.iterdir()):
            if p.suffix.lower() in (".geojson", ".json", ".csv"):
                res = ingest_usace_fuds(p)
                logger.info("USACE FUDS (%s): %d structures, %d signals", p.name, len(res.structures), len(res.signals))
                batch.extend(res)

    epa_dir = work_dir / "epa_brownfields"
    if epa_dir.is_dir():
        for p in sorted(epa_dir.iterdir()):
            if p.suffix.lower() in (".geojson", ".json", ".csv"):
                res = ingest_epa_brownfields(p)
                logger.info("EPA Brownfields (%s): %d structures, %d signals", p.name, len(res.structures), len(res.signals))
                batch.extend(res)

    sec_dir = work_dir / "sec_abs_ee"
    if sec_dir.is_dir():
        for p in sorted(sec_dir.glob("*.xml")):
            res = ingest_sec_abs_ee_xml(p)
            logger.info("SEC ABS-EE (%s): %d structures, %d signals", p.name, len(res.structures), len(res.signals))
            batch.extend(res)

    nces_dir = work_dir / "nces_ccd"
    if nces_dir.is_dir():
        for p in sorted(nces_dir.iterdir()):
            if p.suffix.lower() in (".csv", ".json"):
                res = ingest_nces_ccd(p)
                logger.info("NCES CCD (%s): %d structures, %d signals", p.name, len(res.structures), len(res.signals))
                batch.extend(res)

    stb_dir = work_dir / "stb_rail"
    stb_paths: list[Path] = []
    if stb_dir.is_dir():
        for p in sorted(stb_dir.iterdir()):
            if p.suffix.lower() in (".geojson", ".json", ".csv"):
                stb_paths.append(p)
                res = ingest_stb_rail(p)
                logger.info("STB/FRA Rail (%s): %d structures, %d signals", p.name, len(res.structures), len(res.signals))
                batch.extend(res)
    if fema_structures and stb_paths:
        orphan_sigs = build_orphaned_rail_signals(fema_structures, stb_paths)
        if orphan_sigs:
            logger.info("Rail Corridor Join: %d orphaned rail structure signals", len(orphan_sigs))
            batch.signals.extend(orphan_sigs)

    ov_dir = work_dir / "overture_fsq_closed"
    if ov_dir.is_dir():
        ov_paths = sorted(
            p
            for p in ov_dir.iterdir()
            if p.suffix.lower() in (".geojson", ".json", ".jsonl", ".ndjson", ".csv", ".parquet")
        )
        if ov_paths:
            res = ingest_overture_fsq_paths(ov_paths, footprint_anchors=fema_structures or None)
            logger.info(
                "Overture/FSQ Closed POIs: %d structures, %d signals",
                len(res.structures),
                len(res.signals),
            )
            batch.extend(res)

    wd_dir = work_dir / "wikidata_closed"
    if wd_dir.is_dir():
        for p in sorted(wd_dir.iterdir()):
            if p.suffix.lower() in (".json", ".geojson", ".jsonl", ".ndjson", ".csv"):
                res = ingest_wikidata_closed(p)
                logger.info(
                    "Wikidata Closed Venues (%s): %d structures, %d signals",
                    p.name,
                    len(res.structures),
                    len(res.signals),
                )
                batch.extend(res)

    ct_dir = work_dir / "cinema_treasures"
    if ct_dir.is_dir():
        for p in sorted(ct_dir.iterdir()):
            if p.suffix.lower() in (".geojson", ".json", ".csv", ".html", ".htm"):
                res = ingest_cinema_treasures(p)
                logger.info(
                    "Cinema Treasures (%s): %d structures, %d signals",
                    p.name,
                    len(res.structures),
                    len(res.signals),
                )
                batch.extend(res)

    lic_dir = work_dir / "closed_business_licenses"
    if lic_dir.is_dir():
        for p in sorted(lic_dir.iterdir()):
            if p.suffix.lower() in (".geojson", ".json", ".csv"):
                res = ingest_closed_business_licenses(p)
                logger.info(
                    "Closed Business Licenses (%s): %d structures, %d signals",
                    p.name,
                    len(res.structures),
                    len(res.signals),
                )
                batch.extend(res)

    gnis_dir = work_dir / "gnis_historical"
    if gnis_dir.is_dir():
        for p in sorted(gnis_dir.iterdir()):
            if p.suffix.lower() in (".zip", ".txt", ".csv"):
                res = ingest_gnis_historical(p)
                logger.info(
                    "GNIS Historical (%s): %d structures, %d signals",
                    p.name,
                    len(res.structures),
                    len(res.signals),
                )
                batch.extend(res)

    msha_dir = work_dir / "msha_mines"
    if msha_dir.is_dir():
        for p in sorted(msha_dir.iterdir()):
            if p.suffix.lower() in (".zip", ".txt", ".csv"):
                res = ingest_msha_mines(p)
                logger.info(
                    "MSHA Abandoned Mines (%s): %d structures, %d signals",
                    p.name,
                    len(res.structures),
                    len(res.signals),
                )
                batch.extend(res)

    prisons_dir = work_dir / "hifld_prisons"
    if prisons_dir.is_dir():
        for p in sorted(prisons_dir.iterdir()):
            if p.suffix.lower() in (".geojson", ".json", ".csv"):
                res = ingest_hifld_prisons(p)
                logger.info(
                    "HIFLD Closed Prisons (%s): %d structures, %d signals",
                    p.name,
                    len(res.structures),
                    len(res.signals),
                )
                batch.extend(res)

    nid_dir = work_dir / "usace_nid"
    if nid_dir.is_dir():
        for p in sorted(nid_dir.iterdir()):
            if p.suffix.lower() == ".csv":
                res = ingest_usace_nid(p)
                logger.info(
                    "USACE NID Dams (%s): %d structures, %d signals",
                    p.name,
                    len(res.structures),
                    len(res.signals),
                )
                batch.extend(res)

    return batch


def run_pipeline(
    work_dir: Path,
    out_dir: Path,
    base_url: str,
    version: str,
    scrapers_url: str,
    states: Optional[list[str]] = None,
    shard_releases: bool = False,
) -> tuple[list[BuiltPack], dict]:
    batch = ingest_directory(work_dir)
    packs = slice_to_county_packs(
        batch=batch,
        packs_dir=out_dir / "packs",
        version=version,
        allowed_states=states,
    )
    if shard_releases:
        shards_root = out_dir / "shards"
        if shards_root.exists():
            shutil.rmtree(shards_root)
        for p in packs:
            shard_dir = shards_root / release_shard_for_state(p.state_abbr)
            shard_dir.mkdir(parents=True, exist_ok=True)
            shutil.copy2(p.path, shard_dir / p.filename)
    manifest = build_manifest(
        packs=packs,
        base_url=base_url,
        version=version,
        scrapers_url=scrapers_url,
        shard_releases=shard_releases,
    )
    write_manifest(manifest, out_dir / "manifest.json")
    logger.info("Built %d county packs -> %s", len(packs), out_dir / "manifest.json")
    return packs, manifest


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Mothball Tier 1 Federal ETL & County Slicer")
    parser.add_argument("--work-dir", type=Path, required=True, help="Directory with source subdirectories")
    parser.add_argument("--out-dir", type=Path, required=True, help="Output directory for packs/ and manifest.json")
    parser.add_argument(
        "--base-url",
        type=str,
        default="https://github.com/s4wyer/mothball-data/releases/download/latest",
        help="Base URL prefix for generated pack download URLs",
    )
    parser.add_argument(
        "--scrapers-url",
        type=str,
        default="https://raw.githubusercontent.com/s4wyer/mothball-data/main/scrapers.toml",
        help="URL for hot-swappable scrapers.toml",
    )
    parser.add_argument(
        "--version",
        type=str,
        default=datetime.now(timezone.utc).strftime("%Y-%m"),
        help="Release version tag",
    )
    parser.add_argument(
        "--states",
        type=str,
        default="",
        help="Comma-separated state abbreviations to filter (empty = all)",
    )
    parser.add_argument(
        "--seed-sample",
        action="store_true",
        help="If work-dir has no source files, seed realistic Tier 1 sample fixtures before slicing",
    )
    parser.add_argument(
        "--fetch-live",
        action="store_true",
        help="Download fresh live Tier 1 federal datasets into work-dir before running ETL",
    )
    parser.add_argument(
        "--max-per-source",
        type=int,
        default=0,
        help="Maximum records per ArcGIS/API source when using --fetch-live (0 = unlimited)",
    )
    parser.add_argument(
        "--sources",
        type=str,
        default="",
        help="Comma-separated list of sources to fetch with --fetch-live (empty = all 8)",
    )
    parser.add_argument(
        "--shard-releases",
        action="store_true",
        help="Partition output packs into 5 state-range release shards (<= 855 assets each for GitHub Releases)",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    states = [s.strip().upper() for s in args.states.split(",") if s.strip()] or None
    if args.fetch_live:
        only_sources = [s.strip().lower() for s in args.sources.split(",") if s.strip()] or None
        status = fetch_all_live_sources(
            work_dir=args.work_dir,
            states=states,
            max_per_source=(args.max_per_source if args.max_per_source > 0 else None),
            only_sources=only_sources,
        )
        logger.info("Live fetch summary: %s", status)
    elif args.seed_sample:
        seed_sample_sources(args.work_dir)

    run_pipeline(
        work_dir=args.work_dir,
        out_dir=args.out_dir,
        base_url=args.base_url,
        version=args.version,
        scrapers_url=args.scrapers_url,
        states=states,
        shard_releases=args.shard_releases,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

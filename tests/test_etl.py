"""End-to-end verification tests for all 7 Tier 1 federal ETL sources, slicing, zstd, and manifest."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import unittest

from etl.pipeline import run_pipeline


def _decompress_zst(src: Path, dst: Path) -> None:
    try:
        from compression import zstd as stdlib_zstd  # type: ignore[import-not-found]

        with stdlib_zstd.open(src, "rb") as fin, dst.open("wb") as fout:
            shutil.copyfileobj(fin, fout)
        return
    except ImportError:
        pass

    try:
        import zstandard as zstd  # type: ignore

        dctx = zstd.ZstdDecompressor()
        with src.open("rb") as fin, dst.open("wb") as fout:
            dctx.copy_stream(fin, fout)
    except ImportError:
        zstd_bin = shutil.which("zstd")
        assert zstd_bin is not None
        subprocess.run([zstd_bin, "-d", "-f", "-q", str(src), "-o", str(dst)], check=True)


class TestMothballEtlPipeline(unittest.TestCase):
    def test_all_seven_sources_slice_and_manifest(self) -> None:
        with tempfile.TemporaryDirectory(prefix="mothball_etl_test_") as tmp:
            root = Path(tmp)
            work = root / "work"
            out = root / "dist"

            # 1. FEMA USA Structures (should include industrial/commercial >= 450 sqft, skip residential & small)
            (work / "fema").mkdir(parents=True)
            (work / "fema" / "sample.geojson").write_text(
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
                                    "SQFEET": 85000,
                                    "PROP_ADDR": "2400 E Carson St",
                                    "NAME": "South Side Rolling Mill",
                                },
                            },
                            {
                                "type": "Feature",
                                "geometry": {"type": "Point", "coordinates": [-79.95, 40.43]},
                                "properties": {
                                    "BUILD_ID": "PA-RES-SKIP",
                                    "FIPS": "42003",
                                    "OCC_CLS": "Residential",
                                    "PRIM_OCC": "Single Family",
                                    "SQFEET": 2400,
                                },
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )

            # 2. EIA Form 860 (Retired power plant vs operating plant; tests standalone county-name FIPS lookup too)
            (work / "eia_860").mkdir(parents=True)
            (work / "eia_860" / "plants.csv").write_text(
                "Plant Code,Plant Name,Street Address,State,County,County FIPS,Latitude,Longitude,Generator ID,Status,Retirement Year,Energy Source 1,Nameplate Capacity (MW)\n"
                "5501,Brunot Island Retired Unit,1000 River Rd,PA,Allegheny,,40.4648,-80.0432,G1,RE,2015,BIT,153.1\n"
                "5502,Active Solar Farm,200 Sun Ln,PA,Allegheny,42003,40.47,-80.02,G2,OP,,SUN,50.0\n",
                encoding="utf-8",
            )

            # 3. CMS Provider of Services (Terminated hospital vs active)
            (work / "cms_pos").mkdir(parents=True)
            (work / "cms_pos" / "pos.csv").write_text(
                "PRVDR_NUM,FAC_NAME,ST_ADR,CITY_NAME,STATE_CD,FIPS_CNTY_CD,LATITUDE,LONGITUDE,PGM_TRMNTN_CD,TRMNTN_EXPRTN_DT,PRVDR_CTGRY_CD\n"
                "390099,Monongahela Valley Annex,500 Hospital Dr,Pittsburgh,PA,003,40.4312,-79.9421,01,20190815,01\n"
                "390100,Active General Hospital,501 Hospital Dr,Pittsburgh,PA,003,40.4320,-79.9430,00,,01\n",
                encoding="utf-8",
            )

            # 4. USACE FUDS
            (work / "usace_fuds").mkdir(parents=True)
            (work / "usace_fuds" / "fuds.csv").write_text(
                "FUDS_PROP_NUM,PROPERTY_NAME,CITY,STATE,COUNTY_FIPS,LATITUDE,LONGITUDE,ELIGIBILITY,LAST_UPDATED\n"
                "C03PA0042,Neville Island Ordnance Annex,Pittsburgh,PA,42003,40.5061,-80.1291,Eligible,2023-05-01\n",
                encoding="utf-8",
            )

            # 5. EPA Brownfields & Superfund
            (work / "epa_brownfields").mkdir(parents=True)
            (work / "epa_brownfields" / "epa.csv").write_text(
                "REGISTRY_ID,PGM_SYS_ACRNM,PRIMARY_NAME,LOCATION_ADDRESS,STATE_CODE,COUNTY_FIPS,LATITUDE83,LONGITUDE83,UPDATE_DATE\n"
                "110000334455,SEMS,Allegheny River Slag Works,200 Riverfront Way,PA,42003,40.4811,-79.9602,2024-02-10\n",
                encoding="utf-8",
            )

            # 6. SEC EDGAR Form ABS-EE (<= 5% physical occupancy included, 82% excluded)
            (work / "sec_abs_ee").mkdir(parents=True)
            (work / "sec_abs_ee" / "cmbs_ex102.xml").write_text(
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
  <assets>
    <assetNumber>CMBS-8811</assetNumber>
    <reportingPeriodEndDate>2026-10-31</reportingPeriodEndDate>
    <property>
      <propertyName>Occupied Retail Plaza</propertyName>
      <propertyAddress>4000 Forbes Ave</propertyAddress>
      <propertyCity>Pittsburgh</propertyCity>
      <propertyState>PA</propertyState>
      <countyFips>42003</countyFips>
      <latitude>40.4455</latitude>
      <longitude>-79.9541</longitude>
      <propertyTypeCode>RT</propertyTypeCode>
      <mostRecentPhysicalOccupancyPercentage>0.82</mostRecentPhysicalOccupancyPercentage>
    </property>
  </assets>
</assetData>
""",
                encoding="utf-8",
            )

            # 7. NCES CCD (Closed school in Detroit / Wayne County MI 26163)
            (work / "nces_ccd").mkdir(parents=True)
            (work / "nces_ccd" / "schools.csv").write_text(
                "NCESSCH,SCH_NAME,LSTREET1,LCITY,LSTATE,CONUM,LATCOD,LONCOD,SY_STATUS,SURVYEAR\n"
                "261200004812,Cass Technical Annex,2421 Second Ave,Detroit,MI,26163,42.3401,-83.0612,2,2022\n"
                "261200004813,Active Elementary,100 Main St,Detroit,MI,26163,42.3500,-83.0500,1,2024\n",
                encoding="utf-8",
            )

            # 8. STB / FRA Abandoned Rail Corridor (Lake County / Gary IN 18089)
            (work / "stb_rail").mkdir(parents=True)
            (work / "stb_rail" / "abandoned_rail.geojson").write_text(
                json.dumps(
                    {
                        "type": "FeatureCollection",
                        "features": [
                            {
                                "type": "Feature",
                                "geometry": {
                                    "type": "LineString",
                                    "coordinates": [[-87.35, 41.60], [-87.33, 41.61]],
                                },
                                "properties": {
                                    "FRAARCID": 99123,
                                    "STCNTYFIPS": "18089",
                                    "STATEAB": "IN",
                                    "RROWNER1": "EJ&E",
                                    "SUBDIV": "Gary Industrial Spur",
                                    "NET": "A",
                                },
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )

            packs, manifest = run_pipeline(
                work_dir=work,
                out_dir=out,
                base_url="https://example.invalid/releases/2026-12",
                version="2026-12",
                scrapers_url="https://example.invalid/scrapers.toml",
                shard_releases=True,
            )

            # Should produce 3 county packs: IN_089.db.zst, MI_163.db.zst, and PA_003.db.zst
            self.assertEqual(len(packs), 3)
            filenames = [p.filename for p in packs]
            self.assertEqual(filenames, ["IN_089.db.zst", "MI_163.db.zst", "PA_003.db.zst"])

            # Verify manifest.json contents, sharded release URLs, and SHA-256 integrity
            manifest_disk = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest_disk["version"], "2026-12")
            self.assertEqual(len(manifest_disk["packs"]), 3)

            pa_entry = manifest_disk["packs"][2]
            self.assertEqual(pa_entry["county_fips"], "42003")
            self.assertEqual(pa_entry["filename"], "PA_003.db.zst")
            self.assertTrue(pa_entry["url"].endswith("/2026-12-part4/PA_003.db.zst"))
            self.assertEqual(pa_entry["structure_count"], 6)  # FEMA + EIA + CMS + FUDS + EPA + SEC
            self.assertEqual(pa_entry["signal_count"], 5)     # EIA + CMS + FUDS + EPA + SEC
            self.assertTrue((out / "shards" / "part4" / "PA_003.db.zst").is_file())

            pa_zst = out / "packs" / "PA_003.db.zst"
            actual_sha = hashlib.sha256(pa_zst.read_bytes()).hexdigest()
            self.assertEqual(actual_sha, pa_entry["sha256"])

            # Decompress PA_003.db.zst and verify SQLite rows
            pa_db = root / "PA_003.db"
            _decompress_zst(pa_zst, pa_db)
            conn = sqlite3.connect(pa_db)
            try:
                st_count = conn.execute("SELECT COUNT(*) FROM structures").fetchone()[0]
                sig_count = conn.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
                self.assertEqual(st_count, 6)
                self.assertEqual(sig_count, 5)
            finally:
                conn.close()

    def test_new_closed_venue_and_commercial_etl_sources_for_mobile(self) -> None:
        """Verify Overture/FSQ active-POI suppression, Wikidata, Cinema Treasures, and Closed Licenses."""
        with tempfile.TemporaryDirectory(prefix="mothball_etl_mobile_") as tmp:
            root = Path(tmp)
            work = root / "work"
            out = root / "dist"

            # 1. Overture/FSQ closed POIs:
            #    - Carmike 14 (permanently_closed, 0 active POIs nearby -> INCLUDED)
            #    - Strip-mall closed shop with an active open shop 10m away -> SUPPRESSED
            #    - FSQ closed Gayfer's department store (date_closed set -> INCLUDED)
            (work / "overture_fsq_closed").mkdir(parents=True)
            (work / "overture_fsq_closed" / "overture_sample.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps(
                            {
                                "id": "ov-carmike-14",
                                "names": {"primary": "Carmike 14"},
                                "categories": {"primary": "cinema"},
                                "operating_status": "permanently_closed",
                                "addresses": [
                                    {
                                        "freeform": "4900 Government Blvd",
                                        "locality": "Mobile",
                                        "region": "AL",
                                        "postcode": "36693",
                                    }
                                ],
                                "lat": 30.6174,
                                "lon": -88.1599,
                            }
                        ),
                        json.dumps(
                            {
                                "id": "ov-old-bookstore",
                                "names": {"primary": "Old Bookstore"},
                                "categories": {"primary": "department_store"},
                                "operating_status": "permanently_closed",
                                "addresses": [{"freeform": "3200 Airport Blvd", "region": "AL"}],
                                "lat": 30.67585,
                                "lon": -88.12213,
                            }
                        ),
                        json.dumps(
                            {
                                "id": "ov-active-replacement",
                                "names": {"primary": "Men's Wearhouse"},
                                "categories": {"primary": "clothing_store"},
                                "operating_status": "open",
                                "addresses": [{"freeform": "3200 Airport Blvd", "region": "AL"}],
                                "lat": 30.67590,
                                "lon": -88.12210,
                            }
                        ),
                        json.dumps(
                            {
                                "fsq_place_id": "fsq-gayfers-dt",
                                "name": "Gayfer's Downtown",
                                "fsq_category_labels": ["Retail > Department Store"],
                                "date_closed": "1985-10-01",
                                "address": "165 Dauphin St",
                                "locality": "Mobile",
                                "region": "AL",
                                "latitude": 30.6912,
                                "longitude": -88.0421,
                            }
                        ),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            # 2. Wikidata Closed Venues:
            #    - Hank Aaron Stadium (closed 2019, not demolished -> INCLUDED)
            #    - Village 6 Theatre (state=Q56556915 demolished -> EXCLUDED)
            (work / "wikidata_closed").mkdir(parents=True)
            (work / "wikidata_closed" / "mobile_wd.json").write_text(
                json.dumps(
                    {
                        "results": {
                            "bindings": [
                                {
                                    "item": {"value": "http://www.wikidata.org/entity/Q14679126"},
                                    "itemLabel": {"value": "Hank Aaron Stadium"},
                                    "coord": {"value": "Point(-88.11687 30.64574)"},
                                    "closed": {"value": "2019-09-02T00:00:00Z"},
                                    "instanceLabel": {"value": "baseball venue"},
                                },
                                {
                                    "item": {"value": "http://www.wikidata.org/entity/Q41559034"},
                                    "itemLabel": {"value": "Village 6 Theatre"},
                                    "coord": {"value": "Point(-88.14043 30.67206)"},
                                    "closed": {"value": "1997-01-16T00:00:00Z"},
                                    "state": {"value": "http://www.wikidata.org/entity/Q56556915"},
                                    "stateLabel": {"value": "demolished or destroyed"},
                                },
                            ]
                        }
                    }
                ),
                encoding="utf-8",
            )

            # 3. Cinema Treasures:
            #    - Carmike 14 (Closed -> INCLUDED)
            #    - Air Sho Drive-In (demolished=True -> EXCLUDED)
            (work / "cinema_treasures").mkdir(parents=True)
            (work / "cinema_treasures" / "al_mobile.geojson").write_text(
                json.dumps(
                    {
                        "type": "FeatureCollection",
                        "features": [
                            {
                                "type": "Feature",
                                "geometry": {"type": "Point", "coordinates": [-88.159931, 30.617396]},
                                "properties": {
                                    "theater_id": "42106",
                                    "name": "Carmike 14",
                                    "address": "4900 Government Boulevard, Mobile, AL 36693",
                                    "status": "Closed",
                                },
                            },
                            {
                                "type": "Feature",
                                "geometry": {"type": "Point", "coordinates": [-88.081129, 30.756394]},
                                "properties": {
                                    "theater_id": "16196",
                                    "name": "Air Sho Drive-In",
                                    "address": "41 Chieftain Way, Mobile, AL 36610",
                                    "status": "Closed",
                                    "demolished": True,
                                },
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )

            # 4. Closed Business Licenses:
            #    - 165 Dauphin St: 1 closed license, 0 active -> INCLUDED
            #    - 201 Dauphin St: 1 closed + 1 active -> SUPPRESSED
            (work / "closed_business_licenses").mkdir(parents=True)
            (work / "closed_business_licenses" / "mobile_licenses.csv").write_text(
                "license_id,business_name,address,state,lat,lon,status,closed_date\n"
                "LIC-100,Gayfers Downtown,165 Dauphin St,AL,30.6912,-88.0421,Closed,1985-10-01\n"
                "LIC-200,Old Cafe,201 Dauphin St,AL,30.6913,-88.0429,Expired,2022-01-01\n"
                "LIC-201,Dauphin Market,201 Dauphin St,AL,30.6913,-88.0429,Active,\n",
                encoding="utf-8",
            )

            packs, _ = run_pipeline(
                work_dir=work,
                out_dir=out,
                base_url="https://example.invalid/releases/test",
                version="2026-12",
                scrapers_url="https://example.invalid/scrapers.toml",
            )

            self.assertEqual(len(packs), 1)
            self.assertEqual(packs[0].filename, "AL_097.db.zst")

            al_db = root / "AL_097.db"
            _decompress_zst(packs[0].path, al_db)
            conn = sqlite3.connect(al_db)
            try:
                anchors = {
                    row[0]
                    for row in conn.execute("SELECT anchor_key FROM structures").fetchall()
                }
                sig_types = {
                    row[0]
                    for row in conn.execute("SELECT signal_type FROM signals").fetchall()
                }
            finally:
                conn.close()

            self.assertEqual(
                anchors,
                {
                    "overture_places:ov-carmike-14",
                    "fsq_os_places:fsq-gayfers-dt",
                    "wikidata:Q14679126",
                    "cinema_treasures:42106",
                    "closed_license:LIC-100",
                },
            )
            self.assertEqual(
                sig_types,
                {
                    "closed_poi_corroborated",
                    "wikidata_closed_venue",
                    "closed_venue_directory",
                    "closed_business_license",
                },
            )

    def test_ghost_town_and_rural_industrial_sources(self) -> None:
        import zipfile

        with tempfile.TemporaryDirectory(prefix="mothball_ghost_etl_test_") as tmp:
            root = Path(tmp)
            work = root / "work"
            out = root / "dist"

            # 1. FEMA + STB abandoned rail corridor (1 structure within 100m, 1 > 500m away)
            (work / "fema").mkdir(parents=True)
            (work / "fema" / "grain.geojson").write_text(
                json.dumps(
                    {
                        "type": "FeatureCollection",
                        "features": [
                            {
                                "type": "Feature",
                                "geometry": {"type": "Point", "coordinates": [-110.1884, 31.7235]},
                                "properties": {
                                    "BUILD_ID": "AZ-GRAIN-1",
                                    "FIPS": "04003",
                                    "OCC_CLS": "Industrial",
                                    "PRIM_OCC": "Grain Elevator",
                                    "SQFEET": 18000,
                                    "NAME": "Fairbank Siding Elevator",
                                },
                            },
                            {
                                "type": "Feature",
                                "geometry": {"type": "Point", "coordinates": [-110.2100, 31.7235]},
                                "properties": {
                                    "BUILD_ID": "AZ-FAR-2",
                                    "FIPS": "04003",
                                    "OCC_CLS": "Industrial",
                                    "PRIM_OCC": "Warehouse",
                                    "SQFEET": 12000,
                                    "NAME": "Far Warehouse",
                                },
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )
            (work / "stb_rail").mkdir(parents=True)
            (work / "stb_rail" / "rail.geojson").write_text(
                json.dumps(
                    {
                        "type": "FeatureCollection",
                        "features": [
                            {
                                "type": "Feature",
                                "geometry": {
                                    "type": "LineString",
                                    "coordinates": [[-110.1950, 31.7231], [-110.1800, 31.7231]],
                                },
                                "properties": {
                                    "FRAARCID": "9001",
                                    "STCNTYFIPS": "04003",
                                    "STATEAB": "AZ",
                                    "RROWNER1": "SP",
                                    "SUBDIV": "Benson Branch",
                                    "NET": "A",
                                },
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )

            # 2. USGS GNIS Historical (ZIP with Populated Place -> ghost_town, Military -> military, Lake -> skipped)
            (work / "gnis_historical").mkdir(parents=True)
            gnis_txt = (
                "feature_id|feature_name|feature_class|state_name|state_numeric|county_name|county_numeric|map_name|date_created|date_edited|prim_lat_dec|prim_long_dec\n"
                "4533|Fairbank (historical)|Populated Place|Arizona|04|Cochise|003|Fairbank|02/08/1980|06/07/2022|31.7231456|-110.1884107\n"
                "4534|Camp Wallen (historical)|Military|Arizona|04|Cochise|003|Huachuca|02/08/1980|01/01/2020|31.5600|-110.1400\n"
                "4535|Dry Lake (historical)|Lake|Arizona|04|Cochise|003|Willcox|02/08/1980||32.1000|-109.8500\n"
            )
            with zipfile.ZipFile(work / "gnis_historical" / "hist.zip", "w") as zf:
                zf.writestr("Text/HistoricalFeatures_National.txt", gnis_txt)

            # 3. Wikidata Ghost Town without closed_date/state_label -> ghost_town
            (work / "wikidata_closed").mkdir(parents=True)
            (work / "wikidata_closed" / "ghosts.json").write_text(
                json.dumps(
                    {
                        "results": {
                            "bindings": [
                                {
                                    "item": {"value": "http://www.wikidata.org/entity/Q555001"},
                                    "itemLabel": {"value": "Gleeson"},
                                    "coord": {"value": "Point(-109.8308 31.7336)"},
                                    "instanceLabel": {"value": "ghost town"},
                                }
                            ]
                        }
                    }
                ),
                encoding="utf-8",
            )

            # 4. MSHA Abandoned Mines (ZIP latin-1 pipe-delimited: Facility included, Surface skipped)
            (work / "msha_mines").mkdir(parents=True)
            msha_txt = (
                "MINE_ID|CURRENT_MINE_NAME|CURRENT_MINE_TYPE|CURRENT_MINE_STATUS|CURRENT_STATUS_DT|STATE|FIPS_CNTY_CD|FIPS_CNTY_NM|PRIMARY_SIC|LATITUDE|LONGITUDE|NEAREST_TOWN\n"
                "0200100|Tombstone Mill & Smelter|Facility|Abandoned|05/12/1998|AZ|003|Cochise|Silver Ores|31.7100|-110.0600|Tombstone\n"
                "0200101|Open Pit Gravel|Surface|Abandoned|05/12/2005|AZ|003|Cochise|Sand & Gravel|31.7200|-110.0700|Tombstone\n"
            )
            with zipfile.ZipFile(work / "msha_mines" / "Mines.zip", "w") as zf:
                zf.writestr("Mines.txt", msha_txt.encode("latin-1"))

            # 5. HIFLD Closed Prisons (Polygon CLOSED included, OPEN skipped)
            (work / "hifld_prisons").mkdir(parents=True)
            (work / "hifld_prisons" / "prisons.geojson").write_text(
                json.dumps(
                    {
                        "type": "FeatureCollection",
                        "features": [
                            {
                                "type": "Feature",
                                "geometry": {
                                    "type": "Polygon",
                                    "coordinates": [
                                        [
                                            [-109.550, 31.340],
                                            [-109.548, 31.340],
                                            [-109.548, 31.342],
                                            [-109.550, 31.342],
                                            [-109.550, 31.340],
                                        ]
                                    ],
                                },
                                "properties": {
                                    "FACILITYID": "PR-001",
                                    "NAME": "Douglas Minimum Annex",
                                    "ADDRESS": "100 Prison Rd",
                                    "CITY": "Douglas",
                                    "STATE": "AZ",
                                    "COUNTYFIPS": "04003",
                                    "COUNTY": "Cochise",
                                    "TYPE": "STATE",
                                    "STATUS": "CLOSED",
                                    "SOURCEDATE": 1723507200000,
                                },
                            },
                            {
                                "type": "Feature",
                                "geometry": {"type": "Point", "coordinates": [-109.560, 31.350]},
                                "properties": {
                                    "FACILITYID": "PR-002",
                                    "NAME": "Active Facility",
                                    "STATE": "AZ",
                                    "COUNTYFIPS": "04003",
                                    "STATUS": "OPEN",
                                },
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )

            # 6. USACE NID CSV with leading metadata line 0
            (work / "usace_nid").mkdir(parents=True)
            (work / "usace_nid" / "nid.csv").write_text(
                "Data Last Updated:,2026-12-03\n"
                "Dam Name,Other Names,Former Names,NID ID,Primary Purpose,State,County,City,River or Stream Name,Latitude,Longitude,Condition Assessment,Condition Assessment Date,Operational Status,Operational Status Date\n"
                "San Pedro Old Mill Dam,,Old Mill,AZ00991,Hydroelectric,Arizona,Cochise,Fairbank,San Pedro River,31.7210,-110.1870,Poor,06/18/2020,Not Applicable,05/21/2022\n"
                "Active Recreation Dam,,,AZ00992,Recreation,Arizona,Cochise,Benson,San Pedro River,31.9600,-110.2900,Satisfactory,06/18/2024,Normal Operations,05/21/2025\n",
                encoding="utf-8",
            )

            packs, _ = run_pipeline(
                work_dir=work,
                out_dir=out,
                base_url="https://example.invalid/releases/test",
                version="2026-12",
                scrapers_url="https://example.invalid/scrapers.toml",
            )

            self.assertEqual(len(packs), 1)
            self.assertEqual(packs[0].filename, "AZ_003.db.zst")

            az_db = root / "AZ_003.db"
            _decompress_zst(packs[0].path, az_db)
            conn = sqlite3.connect(az_db)
            try:
                rows = dict(conn.execute("SELECT anchor_key, category FROM structures").fetchall())
                sig_rows = conn.execute("SELECT anchor_key, signal_type, weight FROM signals").fetchall()
            finally:
                conn.close()

            self.assertEqual(rows.get("gnis_hist:4533"), "ghost_town")
            self.assertEqual(rows.get("gnis_hist:4534"), "military")
            self.assertNotIn("gnis_hist:4535", rows)
            self.assertEqual(rows.get("wikidata:Q555001"), "ghost_town")
            self.assertEqual(rows.get("msha:0200100"), "industrial")
            self.assertNotIn("msha:0200101", rows)
            self.assertEqual(rows.get("hifld_prison:PR-001"), "industrial")
            self.assertNotIn("hifld_prison:PR-002", rows)
            self.assertEqual(rows.get("usace_nid:AZ00991"), "drains")
            self.assertNotIn("usace_nid:AZ00992", rows)

            sig_by_anchor = {(a, t): w for a, t, w in sig_rows}
            self.assertEqual(sig_by_anchor.get(("gnis_hist:4533", "gnis_historical_place")), 25)
            self.assertEqual(sig_by_anchor.get(("msha:0200100", "msha_abandoned_mine")), 35)
            self.assertEqual(sig_by_anchor.get(("hifld_prison:PR-001", "closed_correctional_facility")), 45)
            self.assertEqual(sig_by_anchor.get(("usace_nid:AZ00991", "nid_distressed_dam")), 30)
            self.assertEqual(sig_by_anchor.get(("fema:AZ-GRAIN-1", "orphaned_rail_structure")), 30)
            self.assertNotIn(("fema:AZ-FAR-2", "orphaned_rail_structure"), sig_by_anchor)


if __name__ == "__main__":
    unittest.main()

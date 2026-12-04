"""Paths, in one place. Everything lives on the Windows drive:

%USERPROFILE%\\Data\\SkyAndSea\\
    landing\\   raw .csv.gz the collectors write (never edited by the pipeline)
    bronze\\    same rows as Parquet, all strings + audit columns, one folder per day
    silver\\    typed, cleaned, flagged
    gold\\      tables that answer questions

Override the root with the env var SKYSEA_ROOT (e.g. an external SSD later).
"""
import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
REFERENCE_DIR = REPO_ROOT / "reference"

ROOT = Path(os.environ.get("SKYSEA_ROOT", Path.home() / "Data" / "SkyAndSea"))
LANDING_ROOT = ROOT / "landing"
# Where bronze/silver/gold are WRITTEN. Default = ROOT. The live build (2026-11-29) sets
# SKYSEA_OUT_ROOT=...\SkyAndSeaLive so it reads the same landing but never overwrites the frozen
# gold that database `skysea` (the eval benchmark, 2026-09-22..10-25) was loaded from.
OUT_ROOT = Path(os.environ.get("SKYSEA_OUT_ROOT", ROOT))
BRONZE = OUT_ROOT / "bronze"
SILVER = OUT_ROOT / "silver"
GOLD = OUT_ROOT / "gold"

LANDING_PI_ROOT = ROOT / "landing_pi"

LANDING_AIS = LANDING_ROOT / "ais"
LANDING_OPENSKY = LANDING_ROOT / "opensky"
# Bronze reads every landing folder; a day found in more than one is merged + de-duplicated.
LANDING_AIS_DIRS = [LANDING_AIS, LANDING_PI_ROOT / "ais"]
LANDING_OPENSKY_DIRS = [LANDING_OPENSKY, LANDING_PI_ROOT / "opensky"]
LANDING_UNLOCODE = LANDING_ROOT / "reference" / "unlocode_code_list.csv"

# Partitioned tables are folders (file_date=YYYY-MM-DD\data.parquet); small tables are one file.
BRONZE_AIS_POSITIONS = BRONZE / "ais_positions"
BRONZE_AIS_STATIC = BRONZE / "ais_static"

SILVER_AIS_POSITIONS = SILVER / "ais_positions"
SILVER_AIS_REJECTED = SILVER / "ais_positions_rejected.parquet"
SILVER_AIS_SHIPS = SILVER / "ais_ships.parquet"
SILVER_AIS_VOYAGES = SILVER / "ais_voyage_reports.parquet"

GOLD_PORTS = GOLD / "ports.parquet"
GOLD_AIS_PORT_CALLS = GOLD / "ais_port_calls.parquet"
GOLD_AIS_PORT_TRAFFIC = GOLD / "ais_port_traffic.parquet"
GOLD_AIS_ETA_ACCURACY = GOLD / "ais_eta_accuracy.parquet"
GOLD_AIS_FLEET_HOURLY = GOLD / "ais_fleet_hourly.parquet"
GOLD_AIS_STATE = GOLD / "_state" / "port_calls.json"

# --- second AIS source: AISHub (2026-12-04) ---
# SKYSEA_AIS_SOURCE=aishub points the SAME AIS scripts (bronze/silver/gold) at their own aishub_* tables, so
# the AISStream tables and numbers are never touched. Landing: the Pi's skysea-aishub collector, copied to
# landing_pi\aishub by SkySeaPullFromPi. AISHub terms: never pass raw positions on; summaries with
# "Data: AISHub contributors" + link only.
AIS_SOURCE = os.environ.get("SKYSEA_AIS_SOURCE", "aisstream")
if AIS_SOURCE == "aishub":
    LANDING_AIS_DIRS = [Path(os.environ.get("SKYSEA_AISHUB_LANDING", LANDING_PI_ROOT / "aishub"))]
    BRONZE_AIS_POSITIONS = BRONZE / "aishub_positions"
    BRONZE_AIS_STATIC = BRONZE / "aishub_static"
    SILVER_AIS_POSITIONS = SILVER / "aishub_positions"
    SILVER_AIS_REJECTED = SILVER / "aishub_positions_rejected.parquet"
    SILVER_AIS_SHIPS = SILVER / "aishub_ships.parquet"
    SILVER_AIS_VOYAGES = SILVER / "aishub_voyage_reports.parquet"
    GOLD_PORTS = GOLD / "aishub_ports.parquet"
    GOLD_AIS_PORT_CALLS = GOLD / "aishub_port_calls.parquet"
    GOLD_AIS_PORT_TRAFFIC = GOLD / "aishub_port_traffic.parquet"
    GOLD_AIS_ETA_ACCURACY = GOLD / "aishub_eta_accuracy.parquet"
    GOLD_AIS_FLEET_HOURLY = None   # not built for AISHub (~10M positions/day: too heavy for the 16 GB PC)
    GOLD_AIS_STATE = GOLD / "_state" / "aishub_port_calls.json"
elif AIS_SOURCE != "aisstream":
    raise ValueError(f"SKYSEA_AIS_SOURCE must be aisstream or aishub, not {AIS_SOURCE!r}")

# --- OpenSky (lesson 3) ---
LANDING_AIRPORTS = LANDING_ROOT / "reference" / "airports.csv"   # OurAirports, public domain

BRONZE_OPENSKY_STATES = BRONZE / "opensky_states"

SILVER_OPENSKY_STATES = SILVER / "opensky_states"
SILVER_OPENSKY_REJECTED = SILVER / "opensky_states_rejected.parquet"
SILVER_OPENSKY_AIRCRAFT = SILVER / "opensky_aircraft.parquet"

GOLD_AIRPORTS = GOLD / "airports.parquet"
GOLD_OPENSKY_FLIGHTS = GOLD / "opensky_flights.parquet"
GOLD_OPENSKY_AIRPORT_TRAFFIC = GOLD / "opensky_airport_traffic.parquet"
GOLD_OPENSKY_ALTITUDE_TOP = GOLD / "opensky_altitude_top.parquet"
GOLD_OPENSKY_EMERGENCIES = GOLD / "opensky_emergencies.parquet"
GOLD_OPENSKY_GNSS_ANOMALIES = GOLD / "opensky_gnss_anomalies.parquet"
GOLD_OPENSKY_AIR_HOURLY = GOLD / "opensky_air_hourly.parquet"

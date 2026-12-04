r"""Load all finished AIS landing days into bronze.  .venv\Scripts\python scripts\run_bronze_ais.py

Every new file is checked first (bronze/landing.py check_file): exactly these columns, and not
bigger than ~3x the largest normal file (2026-11-29: positions max 32.5 MB, static max 12.6 MB).
A rejected file -> its day is not loaded, exit code 1 (refresh stops, health check shows FAIL)."""
import sys
import time

from skysea.bronze.landing import ingest
from skysea.config import AIS_SOURCE, BRONZE_AIS_POSITIONS, BRONZE_AIS_STATIC, LANDING_AIS_DIRS

COLUMNS = {
    "positions": ["window_start", "received_at", "mmsi", "ship_name", "ais_class", "latitude", "longitude",
                  "sog_knots", "cog_deg", "true_heading", "nav_status", "reports_in_window"],
    "static": ["window_start", "received_at", "mmsi", "imo", "ship_name", "call_sign", "ship_type", "destination",
               "eta_month", "eta_day", "eta_hour", "eta_minute", "draught_m", "length_m", "width_m"],
}
MAX_MB = {"positions": 100, "static": 40}
PREFIX = ""
if AIS_SOURCE == "aishub":  # SKYSEA_AIS_SOURCE=aishub: the Pi's aishub_collector.py files (see config.py)
    COLUMNS = {
        "positions": ["fetched_at", "report_time", "mmsi", "latitude", "longitude", "sog_knots", "cog_deg",
                      "true_heading", "rot", "nav_status", "pos_accuracy"],
        "static": ["fetched_at", "report_time", "mmsi", "imo", "ship_name", "call_sign", "ship_type", "destination",
                   "eta", "draught_m", "length_m", "width_m", "dim_a", "dim_b", "dim_c", "dim_d"],
    }
    MAX_MB = {"positions": 600, "static": 150}   # worldwide snapshot every 5 min: ~6x AISStream (12-04 estimate)
    PREFIX = "aishub_"

rejected = 0
for sub, table in [("positions", BRONZE_AIS_POSITIONS), ("static", BRONZE_AIS_STATIC)]:
    t0 = time.time()
    res = ingest([d / sub for d in LANDING_AIS_DIRS], f"{PREFIX}{sub}_*.csv.gz", table, COLUMNS[sub], MAX_MB[sub])
    rejected += len(res["rejected"])
    print(f"bronze {table.name}: {res}  ({time.time() - t0:.0f}s)")
sys.exit(1 if rejected else 0)

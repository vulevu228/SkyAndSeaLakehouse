r"""Load all finished OpenSky landing days into bronze.  .venv\Scripts\python scripts\run_bronze_opensky.py

Every new file is checked first (bronze/landing.py check_file): exactly these columns, and not
bigger than ~3x the largest normal file (2026-11-29: max 104 MB). A rejected file -> its day is
not loaded, exit code 1 (refresh stops, health check shows FAIL)."""
import sys
import time

from skysea.bronze.landing import ingest
from skysea.config import BRONZE_OPENSKY_STATES, LANDING_OPENSKY_DIRS

COLUMNS = ["snapshot_time", "fetched_at", "icao24", "callsign", "origin_country", "time_position", "last_contact",
           "longitude", "latitude", "baro_altitude", "on_ground", "velocity", "true_track", "vertical_rate",
           "sensors", "geo_altitude", "squawk", "spi", "position_source", "category"]
MAX_MB = 300

t0 = time.time()
res = ingest([d / "raw" for d in LANDING_OPENSKY_DIRS], "states_*.csv.gz", BRONZE_OPENSKY_STATES, COLUMNS, MAX_MB)
print(f"bronze opensky_states: {res}  ({time.time() - t0:.0f}s)")
sys.exit(1 if res["rejected"] else 0)

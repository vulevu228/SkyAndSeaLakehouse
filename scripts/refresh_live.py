r"""Daily refresh of the LIVE build: landing -> bronze -> silver -> gold -> Postgres skysea_live.
Run:  .venv\Scripts\python scripts\refresh_live.py [--full] [--force]
Scheduled: Task Scheduler "SkySeaRefreshLive", 09:30 (see scripts\register_refresh_task.ps1).

The frozen build (C:\Users\emira\Data\SkyAndSea\{bronze,silver,gold} + database skysea, the eval
benchmark 2026-09-22..10-25) is never touched: this script sets the live folders + database itself.

Gentle on the PC: below-normal CPU priority, Polars limited to 4 threads, and incremental steps
(only new days; port calls and the flights table only recompute their last day). --full rebuilds
everything (after a code change in silver/gold).

Nothing new: if the last good run saw the same bronze days, it stops after bronze (--force to rerun).
Waits up to 30 min for SkySeaPullFromPi (the Pi -> PC copy) if that is still running.

AISHub (second AIS source, 2026-12-04): the same AIS scripts run again with SKYSEA_AIS_SOURCE=aishub into
their own aishub_* tables. Those steps are OPTIONAL: a failure is logged and recorded in the status file
("aishub"), the remaining AISHub steps are skipped, and the AISStream/OpenSky build carries on unchanged.
Log: C:\Users\emira\Data\SkyAndSeaLive_refresh.log   Status: ...\SkyAndSeaLive_refresh_status.json
"""
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
DATA = Path.home() / "Data"
LIVE_ROOT = DATA / "SkyAndSeaLive"
LOG = DATA / "SkyAndSeaLive_refresh.log"
STATUS = DATA / "SkyAndSeaLive_refresh_status.json"
PULL_TASK = "SkySeaPullFromPi"
# bi view comments (with the data period in them) live in the AskSkySea repo (MCP server lessons)
BI_COMMENTS = Path(r"V:\Projects\GitHub-Projects\AskSkySea\roundB")
BELOW_NORMAL = 0x00004000

ENV = dict(os.environ, SKYSEA_OUT_ROOT=str(LIVE_ROOT), SKYSEA_PG_DB="skysea_live",
           SKYSEA_MERGE_GAP_HOURS="6", POLARS_MAX_THREADS="4", PYTHONPATH=str(REPO / "src"),
           PYTHONIOENCODING="utf-8")
os.environ.update(ENV)  # before importing skysea: config reads the env at import time

from skysea.config import BRONZE_AIS_POSITIONS, BRONZE_OPENSKY_STATES, GOLD, ROOT  # noqa: E402
from skysea.io import loaded_days  # noqa: E402

assert GOLD.parent == LIVE_ROOT and LIVE_ROOT != ROOT, "refusing to run: would write the frozen build"

FULL, FORCE = "--full" in sys.argv, "--force" in sys.argv
INC = [] if FULL else ["--incremental"]
HUB = dict(ENV, SKYSEA_AIS_SOURCE="aishub")
LAST_BRONZE = "bronze aishub"
# (name, script, args, env, optional) - optional = AISHub: never stops the main build
STEPS = [
    ("bronze ais", "run_bronze_ais.py", [], ENV, False),
    ("bronze opensky", "run_bronze_opensky.py", [], ENV, False),
    ("bronze aishub", "run_bronze_ais.py", [], HUB, True),   # all bronze first: then we know if anything is new
    ("silver ais", "run_silver_ais.py", INC, ENV, False),
    ("gold ais", "run_gold_ais.py", INC, ENV, False),
    ("silver aishub", "run_silver_ais.py", INC, HUB, True),
    ("gold aishub", "run_gold_ais.py", INC, HUB, True),
    ("silver opensky", "run_silver_opensky.py", INC, ENV, False),
    ("gold opensky", "run_gold_opensky.py", [], ENV, False),        # full every time: ~1.5 min
    ("postgres", "run_load_postgres.py", INC, ENV, False),         # loads every gold/*.parquet, aishub_* too
]


def log(msg: str) -> None:
    line = f"{datetime.now():%Y-%m-%d %H:%M:%S}  {msg}"
    print(line, flush=True)
    with LOG.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def pull_running() -> bool:
    r = subprocess.run(["schtasks", "/Query", "/TN", PULL_TASK, "/FO", "CSV", "/NH"],
                       capture_output=True, text=True)
    return '"Running"' in r.stdout


def bronze_fingerprint() -> dict:
    return {"ais": sorted(loaded_days(BRONZE_AIS_POSITIONS)), "opensky": sorted(loaded_days(BRONZE_OPENSKY_STATES)),
            "aishub": sorted(loaded_days(BRONZE_AIS_POSITIONS.parent / "aishub_positions"))}


def apply_bi_comments() -> str:
    """Re-apply the bi view comments with the CURRENT period (load drops + re-creates the views)."""
    import psycopg
    with psycopg.connect(host="localhost", port=5432, dbname="skysea_live", user="postgres", autocommit=True) as c:
        lo, hi = c.execute("SELECT min(day), max(day) FROM bi.coverage_daily").fetchone()
        flight_days = c.execute("SELECT count(*) FROM bi.flights_daily").fetchone()[0]
        span = (hi - lo).days + 1
        a = (BI_COMMENTS / "bi_comments.sql").read_text(encoding="utf-8")
        a2 = (a.replace("2026-09-22..2026-10-25", f"{lo}..{hi}")
              .replace("(21 of 34 days present)", f"({flight_days} of {span} days present)"))
        if a2 == a:
            return "WARNING: bi_comments.sql has no period text to replace - comments not applied"
        c.execute(a2)
        c.execute((BI_COMMENTS / "bi_column_comments.sql").read_text(encoding="utf-8"))
        ro = c.execute("SELECT has_table_privilege('agent_ro', 'bi.airport_ranking', 'SELECT'),"
                       " has_table_privilege('agent_ro', 'gold.opensky_flights', 'INSERT')").fetchone()
        if ro != (True, False):
            return f"WARNING: agent_ro privileges unexpected (select bi, insert gold) = {ro}"
        return f"period {lo}..{hi}, {flight_days} of {span} days with flights"


def main() -> int:
    import ctypes
    ctypes.windll.kernel32.SetPriorityClass(ctypes.windll.kernel32.GetCurrentProcess(), BELOW_NORMAL)
    status =json.loads(STATUS.read_text(encoding="utf-8")) if STATUS.exists() else {}
    for _ in range(60):  # up to 30 min
        if not pull_running():
            break
        log(f"waiting for {PULL_TASK} to finish ...")
        time.sleep(30)
    fp = bronze_fingerprint()
    t_all = time.time()
    log(f"=== refresh start ({'FULL' if FULL else 'incremental'})")
    timings = {}
    hub = "ok"
    for name, script, args, env, optional in STEPS:
        if optional and hub != "ok":
            log(f"{name:<15} skipped (an earlier AISHub step failed)")
            continue
        t0 = time.time()
        r = subprocess.run([sys.executable, str(REPO / "scripts" / script), *args], cwd=REPO, env=env,
                           capture_output=True, text=True, encoding="utf-8", errors="replace",
                           creationflags=BELOW_NORMAL)
        timings[name] = round(time.time() - t0)
        with LOG.open("a", encoding="utf-8") as f:
            f.write(r.stdout[-6000:] + (r.stderr[-3000:] if r.returncode else ""))
        log(f"{name:<15} {'OK' if r.returncode == 0 else f'FAILED (exit {r.returncode})'}"
            f"{' (optional, main build continues)' if r.returncode and optional else ''}  {timings[name]} s")
        if optional and r.returncode:
            hub = f"failed at {name} (exit {r.returncode})"
        if name == LAST_BRONZE:
            fp = bronze_fingerprint()
            if not FORCE and fp == status.get("bronze_days") and status.get("ok"):
                log("no new bronze day since the last good run: nothing to do")
                return 0
        if r.returncode and not optional:
            STATUS.write_text(json.dumps({**status, "ok": False, "failed_step": name, "at": datetime.now(timezone.utc)
                                          .isoformat(), "timings_s": timings, "aishub": hub}, indent=1), encoding="utf-8")
            return r.returncode
    note = apply_bi_comments()
    log(f"bi comments: {note}")
    total = round(time.time() - t_all)
    STATUS.write_text(json.dumps({"ok": not note.startswith("WARNING"), "at": datetime.now(timezone.utc).isoformat(),
                                  "mode": "full" if FULL else "incremental", "total_s": total, "timings_s": timings,
                                  "bi_comments": note, "bronze_days": fp, "aishub": hub}, indent=1), encoding="utf-8")
    log(f"=== refresh done in {total} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())

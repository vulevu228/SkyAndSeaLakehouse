r"""Rebuild silver OpenSky from bronze and print a data-quality report.
Run:  .venv\Scripts\python scripts\run_silver_opensky.py [--incremental]

--incremental: only the bronze days silver does not have yet (see silver/incremental.py); the
flag report at the end is skipped then."""
import sys
import time

import polars as pl

from skysea.console import setup
from skysea.config import (BRONZE_OPENSKY_STATES, SILVER_OPENSKY_AIRCRAFT, SILVER_OPENSKY_REJECTED,
                           SILVER_OPENSKY_STATES)
from skysea.io import replace_table, scan, write_day, write_file
from skysea.silver import incremental as inc
from skysea.silver.opensky import CARRY_COLS, build_aircraft, build_states_day

setup()
counts = {"good": 0, "rejected": 0}
rejected_days = []
mode, days, why = inc.plan(BRONZE_OPENSKY_STATES, SILVER_OPENSKY_STATES, "--incremental" in sys.argv)
print(f"silver opensky: {mode.upper()} ({why})")
state = {"carry": None}


def build(target):
    carry = state["carry"]  # each transponder's last position so far, handed from one day to the next
    for day in days:
        t0 = time.time()
        bronze_day = pl.scan_parquet(BRONZE_OPENSKY_STATES / f"file_date={day}" / "data.parquet").with_columns(
            pl.lit(day).str.to_date().alias("file_date"))
        good, rejected, carry = build_states_day(bronze_day, carry)
        counts["good"] += write_day(good.sort("icao24", "snapshot_time"), target, day)
        counts["rejected"] += rejected.height
        rejected_days.append(rejected)
        print(f"  {day}  {good.height:>10,} good  {rejected.height:>7,} rejected  ({time.time() - t0:.1f}s)")
    state["carry"] = carry


print("writing silver opensky_states, one day at a time:")
t0 = time.time()
if mode == "full":
    replace_table(SILVER_OPENSKY_STATES, build)
    write_file(pl.concat(rejected_days), SILVER_OPENSKY_REJECTED)
else:
    if days:  # no new day = no carry-over needed
        state["carry"] = inc.load_carry(SILVER_OPENSKY_STATES, CARRY_COLS, "icao24", "snapshot_time")
    build(SILVER_OPENSKY_STATES)  # each day file is written atomically, straight into the table
    inc.append_rejected(SILVER_OPENSKY_REJECTED, rejected_days)
if days:
    inc.save_carry(SILVER_OPENSKY_STATES, state["carry"], days[-1])
print(f"  states done in {time.time() - t0:.0f}s")
t0 = time.time()
states = scan(SILVER_OPENSKY_STATES)
# 1/32 of the transponders at a time (one aircraft only depends on its own rows): all 128M rows
# at once peaked at 10 GB RAM (2026-11-29), one group ~0.5 GB.
AIRCRAFT_BUCKETS = 32
in_bucket = lambda i: pl.col("icao24").hash(seed=42) % AIRCRAFT_BUCKETS == i  # noqa: E731
aircraft = pl.concat([build_aircraft(states.filter(in_bucket(i))).collect(engine="streaming")
                      for i in range(AIRCRAFT_BUCKETS)]).sort("icao24")
n_aircraft = write_file(aircraft, SILVER_OPENSKY_AIRCRAFT)
print(f"  opensky_aircraft {n_aircraft:,}  ({time.time() - t0:.0f}s)")

n_bronze = (scan(BRONZE_OPENSKY_STATES).filter(pl.col("file_date").dt.to_string("%Y-%m-%d").is_in(days))
            .select(pl.len()).collect().item())
ok = n_bronze == counts["good"] + counts["rejected"]
print(f"\nbronze ({len(days)} day(s)) {n_bronze:,} = silver {counts['good']:,} + rejected {counts['rejected']:,}"
      f" -> {'OK' if ok else 'MISMATCH'}")
if mode == "incremental":
    sys.exit(0 if ok else 1)

print("\nrejected by reason:")
print(pl.read_parquet(SILVER_OPENSKY_REJECTED).group_by("reject_reason").len().sort("len", descending=True))
print("quality flags (rows / transponders):")
flags = ["is_stale_position", "is_speed_suspect", "is_altitude_suspect", "is_position_jump", "is_altitude_jump",
         "is_emergency_squawk", "is_test_transponder"]
print(pl.concat([states.filter(f).select(pl.lit(f).alias("flag"), pl.len().alias("rows"),
                                         pl.col("icao24").n_unique().alias("transponders")).collect() for f in flags]))
print("transponders with unreliable altitude (> 5% suspect states or any altitude jump):")
print(pl.read_parquet(SILVER_OPENSKY_AIRCRAFT).select(pl.len().alias("transponders"),
      pl.col("is_altitude_unreliable").sum().alias("unreliable")))
sys.exit(0 if ok else 1)

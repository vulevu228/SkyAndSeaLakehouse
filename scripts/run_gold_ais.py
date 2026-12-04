r"""Build the gold AIS tables from silver and print the headline numbers.
Run:  .venv\Scripts\python scripts\run_gold_ais.py [--incremental]

--incremental: port calls are only recomputed for each ship's tail (update_port_calls), when the
state file says the old gold was built with the same settings and silver only GREW at the end.
Anything else (first run, other merge gap, a day inserted in the middle) = full build."""
import json
import sys
import time
from datetime import datetime

import polars as pl

from skysea.console import setup
from skysea.config import (GOLD_AIS_ETA_ACCURACY, GOLD_AIS_FLEET_HOURLY, GOLD_AIS_PORT_CALLS,
                           GOLD_AIS_PORT_TRAFFIC, GOLD_AIS_STATE, GOLD_PORTS, LANDING_UNLOCODE,
                           SILVER_AIS_POSITIONS, SILVER_AIS_SHIPS, SILVER_AIS_VOYAGES)
from skysea.gold.ais import (MERGE_GAP_HOURS, N_BUCKETS, STOP_COLS, bucket, build_eta_accuracy,
                             build_fleet_hourly, build_port_calls, build_port_traffic, build_ports,
                             collection_gaps, port_cells, port_weights, update_port_calls)
from skysea.io import loaded_days, scan, write_file

setup()
from skysea.config import AIS_SOURCE  # noqa: E402
if AIS_SOURCE == "aishub" and not SILVER_AIS_POSITIONS.exists():
    print("gold aishub: no AISHub silver yet - nothing to do")
    sys.exit(0)


def write(df, path):
    t0 = time.time()
    n = write_file(df, path)
    print(f"  {path.name:<28} {n:>10,} rows  ({time.time() - t0:.0f}s)")
    return df


positions = scan(SILVER_AIS_POSITIONS)
ships, reports = pl.read_parquet(SILVER_AIS_SHIPS), pl.read_parquet(SILVER_AIS_VOYAGES)

print("writing gold:")
ports = build_ports(str(LANDING_UNLOCODE))
ports = write(ports.join(port_weights(reports, ports), on="locode", how="left")
              .with_columns(pl.col("dest_ships").fill_null(0)), GOLD_PORTS)

# Port calls, 1/N of the ships at a time (a ship's calls only depend on its own rows).
t0 = time.time()
cells = port_cells(ports)
data_start, data_end = positions.select(pl.col("window_start").min().alias("first"),
                                       pl.col("window_start").max().alias("last")).collect().row(0)
gaps = collection_gaps(positions.select(pl.col("window_start").unique()).collect(engine="streaming")["window_start"])
print(f"  merge gap {MERGE_GAP_HOURS:g} h; collection gaps > 2 h: "
      + ("; ".join(f"{a:%Y-%m-%d %H:%M} -> {b:%Y-%m-%d %H:%M}" for a, b in gaps) or "none"))
STATE = GOLD_AIS_STATE   # aishub has its own state file (config.py)
days = sorted(loaded_days(SILVER_AIS_POSITIONS))
settings = {"merge_gap_hours": MERGE_GAP_HOURS, "numbering": "dense-v1"}
state = json.loads(STATE.read_text(encoding="utf-8")) if STATE.exists() else None


def incremental_ok() -> tuple[bool, str]:
    if "--incremental" not in sys.argv:
        return False, "full build requested"
    if state is None or not GOLD_AIS_PORT_CALLS.exists():
        return False, "no state file yet"
    if state["settings"] != settings:
        return False, f"settings changed {state['settings']} -> {settings}"
    if days[:len(state["silver_days"])] != state["silver_days"]:
        return False, "silver changed before the old end (day added in the middle or removed)"
    return True, f"{len(days) - len(state['silver_days'])} new silver day(s)"


inc, why = incremental_ok()
print(f"  port calls: {'INCREMENTAL' if inc else 'FULL'} ({why})")
if inc:
    calls = update_port_calls(pl.read_parquet(GOLD_AIS_PORT_CALLS), positions, cells, ships,
                              datetime.fromisoformat(state["data_end"]), data_start, data_end, gaps)
else:
    parts = []
    for i in range(N_BUCKETS):
        part = positions.select(STOP_COLS).filter(bucket(i)).collect(engine="streaming")
        parts.append(build_port_calls(part, cells, ships, data_start, data_end, gaps))
        print(f"    bucket {i + 1}/{N_BUCKETS}: {part.height:>10,} positions -> {parts[-1].height:>7,} calls")
    calls = pl.concat(parts).sort("mmsi", "arrival")
calls = write(calls, GOLD_AIS_PORT_CALLS)
# Written AFTER the gold file. A crash in between leaves an older data_end: still correct, the next
# run just recomputes a longer tail (everything from that older end on is rebuilt anyway).
STATE.parent.mkdir(parents=True, exist_ok=True)
STATE.write_text(json.dumps({"settings": settings, "silver_days": days, "data_end": data_end.isoformat(),
                             "mode": "incremental" if inc else "full"}, indent=1), encoding="utf-8")
print(f"  (port calls took {time.time() - t0:.0f}s)")
traffic = write(build_port_traffic(calls), GOLD_AIS_PORT_TRAFFIC)
eta = write(build_eta_accuracy(reports, calls, ports), GOLD_AIS_ETA_ACCURACY)
if GOLD_AIS_FLEET_HOURLY is not None:   # None for AISHub (config.py)
    fleet = write(build_fleet_hourly(positions, ships), GOLD_AIS_FLEET_HOURLY)

print("\nport calls: at a port or not / seagoing (valid IMO) or not")
print(calls.group_by(pl.col("locode").is_not_null().alias("at_port"), "is_seagoing").agg(
    pl.len().alias("calls"), pl.col("duration_h").median().round(1).alias("median_h"),
    pl.col("n_stops_merged").mean().round(2).alias("avg_stops_merged")).sort("at_port", "is_seagoing"))

print("busiest ports: SEAGOING cargo + tanker + passenger ships, by distinct ships")
print(traffic.filter(pl.col("is_seagoing") & pl.col("ship_category").is_in(["cargo", "tanker", "passenger"]))
      .group_by("locode", "port_name").agg(pl.col("calls").sum(), pl.col("ships").sum(),
                                           pl.col("median_stay_h").mean().round(1))
      .sort("ships", descending=True).head(20))

print("ETA: stale (already in the past when broadcast) vs usable, seagoing ships")
print(eta.filter("is_seagoing").group_by("is_stale_eta").len().sort("is_stale_eta"))

print("ETA accuracy, seagoing, not stale (hours, + = arrived late) by how far ahead the ETA was announced")
lead = pl.col("lead_h")
print(eta.filter(pl.col("is_seagoing") & ~pl.col("is_stale_eta"))
      .with_columns(pl.when(lead < 6).then(pl.lit("a <6h")).when(lead < 24).then(pl.lit("b 6-24h"))
                    .when(lead < 72).then(pl.lit("c 1-3d")).otherwise(pl.lit("d >3d")).alias("lead"))
      .group_by("lead").agg(pl.len().alias("n"), pl.col("error_h").median().round(1).alias("median_err_h"),
                            pl.col("error_h").abs().median().round(1).alias("median_abs_err_h"),
                            ((pl.col("error_h").abs() <= 2).mean() * 100).round(0).alias("pct_within_2h"))
      .sort("lead"))

if GOLD_AIS_FLEET_HOURLY is None:
    sys.exit(0)
print("fleet: distinct ships seen per hour (all categories), min / median / max")
print(fleet.group_by("hour").agg(pl.col("ships").sum()).select(
    pl.col("ships").min().alias("min"), pl.col("ships").median().alias("median"), pl.col("ships").max().alias("max")))

r"""Rebuild the four silver AIS tables from bronze and print a data-quality report.
Run:  .venv\Scripts\python scripts\run_silver_ais.py [--incremental]   (full ~1-2 min)

--incremental: only the bronze days silver does not have yet (see silver/incremental.py); the
heavy all-rows report at the end is skipped then."""
import sys
import time

import polars as pl

from skysea.console import setup
from skysea.config import (AIS_SOURCE, BRONZE_AIS_POSITIONS, BRONZE_AIS_STATIC, SILVER_AIS_POSITIONS,
                           SILVER_AIS_REJECTED, SILVER_AIS_SHIPS, SILVER_AIS_VOYAGES)
from skysea.io import replace_table, scan, write_day, write_file
from skysea.silver import incremental as inc
from skysea.silver.ais import (CARRY_COLS, build_positions_day, build_ships, build_voyage_reports,
                               hub_positions_as_ais, hub_static_as_ais, read_reference, type_static)

setup()
if AIS_SOURCE == "aishub" and not BRONZE_AIS_POSITIONS.exists():
    print("silver aishub: no AISHub bronze yet (first finished day not copied to the PC) - nothing to do")
    sys.exit(0)
# SKYSEA_AIS_SOURCE=aishub: AISHub columns -> AISStream columns first, then everything runs unchanged
as_ais_pos = hub_positions_as_ais if AIS_SOURCE == "aishub" else (lambda lf: lf)
as_ais_static = hub_static_as_ais if AIS_SOURCE == "aishub" else (lambda lf: lf)
nav = read_reference("ais_nav_status.csv").with_columns(pl.col("nav_status").cast(pl.Int16))
counts = {"bronze": 0, "good": 0, "rejected": 0, "dups": 0}
rejected_days = []
mode, days, why = inc.plan(BRONZE_AIS_POSITIONS, SILVER_AIS_POSITIONS, "--incremental" in sys.argv)
print(f"silver ais: {mode.upper()} ({why})")
state = {"carry": None}


def build(target):
    carry = state["carry"]  # each ship's last fix so far, handed from one day to the next
    for day in days:
        t0 = time.time()
        bronze_day = as_ais_pos(pl.scan_parquet(BRONZE_AIS_POSITIONS / f"file_date={day}" / "data.parquet")).with_columns(
            pl.lit(day).str.to_date().alias("file_date"))
        good, rejected, dups, carry = build_positions_day(bronze_day, carry, nav)
        counts["bronze"] += good.height + rejected.height + dups
        counts["good"] += write_day(good.sort("mmsi", "window_start"), target, day)
        counts["rejected"] += rejected.height
        counts["dups"] += dups
        rejected_days.append(rejected)
        print(f"  {day}  {good.height:>10,} good  {rejected.height:>7,} rejected  ({time.time() - t0:.1f}s)")
    state["carry"] = carry


print("writing silver positions, one day at a time:")
t0 = time.time()
if mode == "full":
    replace_table(SILVER_AIS_POSITIONS, build)
    write_file(pl.concat(rejected_days), SILVER_AIS_REJECTED)
else:
    if days:  # no new day = no carry-over needed
        state["carry"] = inc.load_carry(SILVER_AIS_POSITIONS, CARRY_COLS, "mmsi", "window_start")
    build(SILVER_AIS_POSITIONS)  # each day file is written atomically, straight into the table
    inc.append_rejected(SILVER_AIS_REJECTED, rejected_days)
if days:
    inc.save_carry(SILVER_AIS_POSITIONS, state["carry"], days[-1])
print(f"  positions done in {time.time() - t0:.0f}s")

t0 = time.time()
# 1/8 of the ships at a time (both tables are per MMSI): all 20M static rows at once = 3.4 GB+ RAM.
in_bucket = lambda i: pl.col("mmsi").hash(seed=42) % 8 == i  # noqa: E731
static = lambda i: type_static(as_ais_static(scan(BRONZE_AIS_STATIC))).filter(in_bucket(i))  # noqa: E731
ships = write_file(pl.concat([build_ships(static(i)).collect() for i in range(8)]).sort("mmsi"), SILVER_AIS_SHIPS)
voyages = write_file(pl.concat([build_voyage_reports(static(i)).collect() for i in range(8)])
                     .sort("mmsi", "first_reported", "destination", "eta", nulls_last=True), SILVER_AIS_VOYAGES)
print(f"  ais_ships {ships:,}  ais_voyage_reports {voyages:,}  ({time.time() - t0:.0f}s)")

# Every bronze row must end up in exactly one place - the core silver guarantee (for the days built).
n_bronze = (scan(BRONZE_AIS_POSITIONS).filter(pl.col("file_date").dt.to_string("%Y-%m-%d").is_in(days))
            .select(pl.len()).collect().item())
ok = n_bronze == counts["good"] + counts["rejected"] + counts["dups"]
print(f"\nbronze ({len(days)} day(s)) {n_bronze:,} = silver {counts['good']:,} + rejected {counts['rejected']:,}"
      f" + duplicates {counts['dups']:,} -> {'OK' if ok else 'MISMATCH'}")
if mode == "incremental":
    sys.exit(0 if ok else 1)

pos = scan(SILVER_AIS_POSITIONS)
print("\nrejected by reason:")
print(pl.read_parquet(SILVER_AIS_REJECTED).group_by("reject_reason").len().sort("len", descending=True))
print("positions by transmitter kind + flags:")
print(pos.group_by("mmsi_kind").agg(
    pl.len().alias("rows"), pl.col("mmsi").n_unique().alias("ids"),
    pl.col("is_position_jump").sum().alias("jumps"), pl.col("is_speed_suspect").sum().alias("speed_suspect"),
    pl.col("sog_knots").null_count().alias("speed_null"), pl.col("cog_deg").null_count().alias("course_null"),
).sort("rows", descending=True).collect(engine="streaming"))
print("ships by category:")
print(pl.read_parquet(SILVER_AIS_SHIPS).group_by("ship_category").agg(
    pl.len().alias("ships"), pl.col("imo_valid").sum().alias("valid_imo"),
    pl.col("is_size_suspect").sum().alias("size_suspect")).sort("ships", descending=True))
print("voyage reports:")
print(pl.read_parquet(SILVER_AIS_VOYAGES).select(
    pl.len().alias("reports"), pl.col("mmsi").n_unique().alias("ships"),
    pl.col("eta").is_not_null().sum().alias("with_eta"),
    pl.col("destination_is_placeholder").sum().alias("placeholder_dest")))
sys.exit(0 if ok else 1)

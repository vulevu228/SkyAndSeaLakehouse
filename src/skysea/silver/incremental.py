"""Silver positions/states, NEW days only (the daily refresh of the live build).

Silver is already built one day at a time; the only thing a day needs from the days before it is
the carry-over table (each ship's / aircraft's last fix, see silver/ais.py flag_jumps). The
sequential full build hands it from day to day in memory. Here it is saved next to the table
(<table>._state\\carry.parquet + through_day), so the next run continues where the last one stopped.

Incremental is only allowed when the new bronze days all come AFTER the last silver day. A day that
turns up in the middle (late Pi backfill) changes the carry-over for every later day -> full build.
"""
import json
from pathlib import Path

import polars as pl

from skysea.io import loaded_days, scan, write_file


def plan(bronze: Path, silver: Path, incremental: bool) -> tuple[str, list[str], str]:
    """-> (mode 'full' | 'incremental', days to build, reason)."""
    b = sorted(loaded_days(bronze))
    if not incremental:
        return "full", b, "full build requested"
    have = sorted(loaded_days(silver))
    if not have:
        return "full", b, "no silver yet"
    if set(have) - set(b):
        return "full", b, "silver has days that bronze does not"
    new = sorted(set(b) - set(have))
    if new and new[0] < have[-1]:
        return "full", b, f"new bronze day {new[0]} lies before the last silver day {have[-1]}"
    return "incremental", new, f"{len(new)} new day(s)"


def _state_dir(table: Path) -> Path:
    return table.with_name(table.name + "._state")


def load_carry(table: Path, cols: list[str], key: str, order: str) -> pl.DataFrame | None:
    """The saved carry-over if it belongs to the last silver day, else rebuilt from silver itself
    (last row per key over all days = what the sequential build ends with)."""
    have = sorted(loaded_days(table))
    if not have:
        return None
    meta, path = _state_dir(table) / "carry.json", _state_dir(table) / "carry.parquet"
    if meta.exists() and path.exists() and json.loads(meta.read_text())["through_day"] == have[-1]:
        return pl.read_parquet(path)
    print(f"  carry-over: rebuilding from silver {table.name} (no saved state for {have[-1]})")
    # Not sort(all rows): 128M OpenSky rows sorted in memory took the PC to 13.5 GB (2026-11-29).
    # Latest time per key first (a streaming group_by), then only those rows.
    lf = scan(table).select(cols)
    last = lf.group_by(key).agg(pl.col(order).max().alias("_last"))
    return (lf.join(last, on=key).filter(pl.col(order) == pl.col("_last")).drop("_last")
            .collect(engine="streaming").unique(key, keep="last"))


def save_carry(table: Path, carry: pl.DataFrame | None, through_day: str) -> None:
    if carry is None:
        return
    d = _state_dir(table)
    write_file(carry, d / "carry.parquet")
    (d / "carry.json").write_text(json.dumps({"through_day": through_day}), encoding="utf-8")


def append_rejected(path: Path, new: list[pl.DataFrame]) -> int:
    """Rejected rows of the new days added to the existing file (same order as a full build)."""
    parts = ([pl.read_parquet(path)] if path.exists() else []) + [d for d in new if d.height]
    if not parts:
        return 0
    return write_file(pl.concat(parts, how="diagonal_relaxed"), path)

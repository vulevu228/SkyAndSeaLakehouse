"""Landing CSV.gz -> bronze Parquet, one folder per day. Raw, all strings. Used for AIS (positions,
static) and OpenSky (states): bronze does not care what is inside the file.

Only finished days (*.csv.gz) are loaded; today's plain .csv is still being written by the
collector. Audit columns:
  source_file  landing file the row came from (lineage / replay)
  file_date    UTC day of that file (the partition folder)
  ingested_at  when this pipeline loaded it

Reruns are safe: days that already have a bronze folder are skipped.

Several landing folders can feed one table (laptop landing\ + Raspberry Pi landing_pi\). Normally
each day lives in exactly one of them; if a day turns up in two (e.g. a test run on the other
machine), both files are read and exact duplicate rows are dropped, so nothing is counted twice.
"""
import csv
import gzip
import re
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

from skysea.io import loaded_days, write_day

DAY = re.compile(r"(\d{4}-\d{2}-\d{2})")


def read_landing(path: Path) -> pl.DataFrame:
    # infer_schema=False = every column is a String, exactly as the collector wrote it.
    # Typing happens in silver, where every failed cast is counted - a bad value can never break the load.
    # Polars decompresses .gz itself; quoted fields ("SHIP, NAME") are handled by the CSV parser.
    return pl.read_csv(path, infer_schema=False).with_columns(
        pl.lit(path.name).alias("source_file"),
        pl.lit(datetime.now(timezone.utc)).alias("ingested_at"),
    )


def read_day(paths: list[Path]) -> pl.DataFrame:
    """One UTC day from one or more landing files. Duplicates = same values in every collector column."""
    if len(paths) == 1:
        return read_landing(paths[0])
    df = pl.concat([read_landing(p) for p in paths], how="diagonal_relaxed")
    data_cols = [c for c in df.columns if c not in ("source_file", "ingested_at")]
    return df.unique(subset=data_cols, keep="first", maintain_order=True)


def header(path: Path) -> list[str]:
    """Column names from the first line only. Opening the .gz as a text stream and reading one
    line costs nothing, even for a 100 MB file (Polars would unpack the whole file first)."""
    with gzip.open(path, "rt", encoding="utf-8", newline="") as f:
        return next(csv.reader(f), [])


def check_file(path: Path, expected_columns: list[str] | None, max_mb: float | None) -> str | None:
    """Why this landing file must NOT be loaded, or None if it looks normal.

    A broken or tampered collector shows up here first: a file far bigger than usual, or columns
    nobody expects. Column ORDER does not matter (everything is read by name), only the set."""
    mb = path.stat().st_size / 2**20
    if max_mb is not None and mb > max_mb:
        return f"{mb:.0f} MB, above the {max_mb:g} MB limit"
    if expected_columns is not None:
        cols = header(path)
        extra = [c for c in cols if c not in expected_columns]
        missing = [c for c in expected_columns if c not in cols]
        if extra or missing:
            return f"unexpected columns {extra}, missing columns {missing}"
    return None


def ingest(landing_dirs: Path | list[Path], pattern: str, table: Path,
           expected_columns: list[str] | None = None, max_mb: float | None = None) -> dict:
    """Load every landing day that bronze does not have yet. With expected_columns / max_mb set,
    each new file is checked first (check_file); a day with ANY rejected file is not loaded at all,
    so it gets no bronze folder and is checked again on the next run (after the file is fixed)."""
    dirs = [landing_dirs] if isinstance(landing_dirs, Path) else landing_dirs
    by_day: dict[str, list[Path]] = {}
    for d in dirs:
        for f in sorted(d.glob(pattern)):
            by_day.setdefault(DAY.search(f.name).group(1), []).append(f)
    done = loaded_days(table)
    new = sorted(day for day in by_day if day not in done)

    rejected = {}  # file -> reason
    for day in new:
        for f in by_day[day]:
            reason = check_file(f, expected_columns, max_mb)
            if reason:
                rejected[str(f)] = reason
                print(f"  REJECTED {f}: {reason} -> day {day} not loaded; fix or remove the file, then rerun")
    bad_days = {DAY.search(Path(f).name).group(1) for f in rejected}
    load = [day for day in new if day not in bad_days]

    rows = 0
    for day in load:
        rows += write_day(read_day(by_day[day]), table, day)
    return {"files_new": sum(len(by_day[d]) for d in load),
            "files_skipped": sum(len(v) for d, v in by_day.items() if d in done),
            "days_from_2_folders": sum(len(by_day[d]) > 1 for d in load), "rows_written": rows,
            "rejected": rejected}

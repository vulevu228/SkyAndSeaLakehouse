"""Bronze over several landing folders (laptop landing\ + Raspberry Pi landing_pi\)."""
import gzip

import polars as pl

from skysea.bronze.landing import ingest


def _gz(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as f:
        f.write(text)


def test_ingest_two_folders_merges_overlap_without_duplicates(tmp_path):
    laptop, pi_dir, table = tmp_path / "landing", tmp_path / "landing_pi", tmp_path / "bronze"
    _gz(laptop / "states_2026-10-28.csv.gz", "icao24,t\na,1\nb,1\n")
    _gz(pi_dir / "states_2026-10-29.csv.gz", "icao24,t\nc,2\n")
    _gz(pi_dir / "states_2026-10-28.csv.gz", "icao24,t\nb,1\nd,3\n")   # overlap: b is a duplicate
    res = ingest([laptop, pi_dir], "states_*.csv.gz", table)
    assert res == {"files_new": 3, "files_skipped": 0, "days_from_2_folders": 1, "rows_written": 4,
                   "rejected": {}}
    day = pl.read_parquet(table / "file_date=2026-10-28" / "data.parquet")
    assert sorted(day["icao24"].to_list()) == ["a", "b", "d"]
    assert ingest([laptop, pi_dir], "states_*.csv.gz", table)["files_skipped"] == 3   # rerun = no-op


def test_file_with_unexpected_column_is_rejected_and_its_day_not_loaded(tmp_path):
    landing, table = tmp_path / "landing", tmp_path / "bronze"
    _gz(landing / "states_2026-10-28.csv.gz", "icao24,t\na,1\n")
    _gz(landing / "states_2026-10-29.csv.gz", "icao24,t,evil\nb,2,x\n")   # a column nobody expects
    res = ingest(landing, "states_*.csv.gz", table, expected_columns=["icao24", "t"])
    assert res["files_new"] == 1 and res["rows_written"] == 1
    [(name, reason)] = res["rejected"].items()
    assert name.endswith("states_2026-10-29.csv.gz") and "evil" in reason
    assert not (table / "file_date=2026-10-29").exists()      # no folder -> checked again next run
    _gz(landing / "states_2026-10-29.csv.gz", "icao24,t\nb,2\n")         # file repaired
    res = ingest(landing, "states_*.csv.gz", table, expected_columns=["icao24", "t"])
    assert res["rejected"] == {} and res["files_new"] == 1 and res["files_skipped"] == 1


def test_file_far_too_big_is_rejected(tmp_path):
    landing, table = tmp_path / "landing", tmp_path / "bronze"
    _gz(landing / "states_2026-10-28.csv.gz", "icao24,t\na,1\n")
    res = ingest(landing, "states_*.csv.gz", table, max_mb=0.000001)
    assert res["rows_written"] == 0 and "MB limit" in next(iter(res["rejected"].values()))

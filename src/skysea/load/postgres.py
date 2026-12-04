"""Gold Parquet -> PostgreSQL (database skysea, schema gold), for SQL practice and Power BI.

Parquet stays the source of truth: Postgres is a serving copy that is rebuilt from gold on
every load, so it can be dropped at any time (DROP DATABASE skysea) and re-made in a minute.

Password: %APPDATA%\\postgresql\\pgpass.conf, same as the other trackers (libpq reads it).
"""
import io
import os
import time
from pathlib import Path

import polars as pl
import psycopg

CONN = {"host": "localhost", "port": 5432, "user": "postgres"}
# skysea = frozen eval benchmark (2026-09-22..10-25); the live build loads SKYSEA_PG_DB=skysea_live
DBNAME = os.environ.get("SKYSEA_PG_DB", "skysea")
SCHEMA = "gold"
CHUNK_ROWS = 250_000  # COPY in slices so a 2.6M-row table never sits in memory as one CSV string

# Polars -> Postgres. Unsigned ints get the next bigger signed type (Postgres has no unsigned).
PG_TYPES = {
    pl.String: "text", pl.Boolean: "boolean", pl.Date: "date",
    pl.Int8: "smallint", pl.Int16: "smallint", pl.UInt8: "smallint",
    pl.Int32: "integer", pl.UInt16: "integer",
    pl.Int64: "bigint", pl.UInt32: "bigint",
    pl.Float32: "real", pl.Float64: "double precision",
}

# Keys + indexes per table: what the views and Power BI relationships join or filter on.
KEYS = {
    "airports": {"pk": ["airport"]},
    "ports": {"pk": ["locode"]},
    "opensky_flights": {"pk": ["flight_id"], "idx": [["start"], ["dep_airport"], ["arr_airport"]]},
    "opensky_airport_traffic": {"pk": ["airport", "day", "is_jet_speed"], "idx": [["day"]]},
    "opensky_emergencies": {"pk": ["icao24", "episode"]},
    "opensky_gnss_anomalies": {"pk": ["day", "lat_cell", "lon_cell"]},
    "opensky_air_hourly": {"pk": ["hour"]},
    "ais_port_calls": {"pk": ["call_id"], "idx": [["arrival"], ["locode"], ["mmsi"]]},
    "ais_port_traffic": {"idx": [["locode"]]},
    "ais_eta_accuracy": {"idx": [["call_id"]]},
    "ais_fleet_hourly": {"pk": ["hour", "ship_category"]},
    # second AIS source (SKYSEA_AIS_SOURCE=aishub, since 2026-12-04)
    "aishub_ports": {"pk": ["locode"]},
    "aishub_port_calls": {"pk": ["call_id"], "idx": [["arrival"], ["locode"], ["mmsi"]]},
    "aishub_port_traffic": {"idx": [["locode"]]},
    "aishub_eta_accuracy": {"idx": [["call_id"]]},
}


def pg_type(dtype) -> str:
    if isinstance(dtype, pl.Datetime):
        return "timestamptz" if dtype.time_zone else "timestamp"
    return PG_TYPES[dtype.base_type()]


def q(name: str) -> str:
    """Quote an identifier: some gold columns are SQL keywords (start, end, hour, day)."""
    return '"' + name.replace('"', '""') + '"'


def ensure_database() -> None:
    with psycopg.connect(**CONN, dbname="postgres", autocommit=True) as conn:
        if not conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", [DBNAME]).fetchone():
            conn.execute(f"CREATE DATABASE {DBNAME}")
        # The server's default zone is Europe/Istanbul: without this, ts::date in the views (and in
        # Power BI's session) cuts days at Istanbul midnight. Every client of skysea sees UTC.
        conn.execute(f"ALTER DATABASE {DBNAME} SET timezone TO 'UTC'")


def connect() -> psycopg.Connection:
    conn = psycopg.connect(**CONN, dbname=DBNAME)
    conn.execute("SET TIME ZONE 'UTC'")  # naive UTC text in COPY -> correct timestamptz
    return conn


def for_copy(df: pl.DataFrame) -> pl.DataFrame:
    """Timestamps as naive UTC (session is UTC), so the CSV text needs no offset parsing."""
    return df.with_columns(
        pl.col(c).dt.convert_time_zone("UTC").dt.replace_time_zone(None)
        for c, t in df.schema.items() if isinstance(t, pl.Datetime) and t.time_zone)


def load_table(conn: psycopg.Connection, path: Path) -> int:
    """Rebuild one table inside the caller's transaction: readers keep the old rows until commit."""
    name = path.stem
    df = pl.read_parquet(path)
    cols = ", ".join(f"{q(c)} {pg_type(t)}" for c, t in df.schema.items())
    keys = KEYS.get(name, {})
    table = f"{SCHEMA}.{name}"
    conn.execute(f"DROP TABLE IF EXISTS {table} CASCADE")  # CASCADE drops views; views.sql re-creates
    conn.execute(f"CREATE TABLE {table} ({cols})")
    copy_rows(conn, table, df)
    # Keys after the data: building an index once is much faster than updating it per row.
    if "pk" in keys:
        conn.execute(f"ALTER TABLE {table} ADD PRIMARY KEY ({', '.join(q(c) for c in keys['pk'])})")
    for i, idx_cols in enumerate(keys.get("idx", [])):
        conn.execute(f"CREATE INDEX {name}_ix{i} ON {table} ({', '.join(q(c) for c in idx_cols)})")
    return df.height


def copy_rows(conn: psycopg.Connection, table: str, df: pl.DataFrame) -> None:
    out = for_copy(df)
    column_list = ", ".join(q(c) for c in df.columns)
    with conn.cursor().copy(f"COPY {table} ({column_list}) FROM STDIN (FORMAT csv)") as copy:
        for chunk in out.iter_slices(CHUNK_ROWS):
            buf = io.BytesIO()
            chunk.write_csv(buf, include_header=False, null_value="")
            copy.write(buf.getvalue())


# Tables that are only TOPPED UP in an incremental load: (column that grows, version of the gold
# build). Flights: 8.6M rows = 7.7 min to reload, but a flight that ended > 1 day before the old
# end can never change (gold/opensky.py is deterministic since "det-v1"), so only the tail is swapped.
TAIL_TABLES = {"opensky_flights": ("end", "det-v1")}
TAIL_OVERLAP = "1 day"


def load_tail(conn: psycopg.Connection, path: Path, col: str) -> int | None:
    """Delete the rows with <col> in the last TAIL_OVERLAP and copy them again from Parquet.
    None = cannot top up (no table yet / other columns / other version) -> caller does a full load."""
    name, table = path.stem, f"{SCHEMA}.{path.stem}"
    version = TAIL_TABLES[name][1]
    df = pl.scan_parquet(path)
    cols = df.collect_schema().names()
    row = conn.execute("SELECT version FROM gold.load_state WHERE table_name = %s", [name]).fetchone()
    pg_cols = [r[0] for r in conn.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s"
        " ORDER BY ordinal_position", [SCHEMA, name])]
    if row is None or row[0] != version or pg_cols != cols:
        return None
    cutoff = conn.execute(f"SELECT max({q(col)}) - interval '{TAIL_OVERLAP}' FROM {table}").fetchone()[0]
    if cutoff is None:
        return None
    conn.execute(f"DELETE FROM {table} WHERE {q(col)} >= %s", [cutoff])
    tail = df.filter(pl.col(col) >= pl.lit(cutoff)).collect()
    copy_rows(conn, table, tail)
    return pl.scan_parquet(path).select(pl.len()).collect().item()


def load_all(gold_dir: Path, views_sql: Path, incremental: bool = False) -> list[tuple[str, int, int, float]]:
    """Load every gold table, re-create the views, analyze, and check counts against Parquet.
    incremental=True: TAIL_TABLES are topped up instead of rebuilt (when their state allows it)."""
    ensure_database()
    report = []
    with connect() as conn:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
        conn.execute(f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.load_runs (
            loaded_at timestamptz DEFAULT now(), table_name text, parquet_rows bigint,
            pg_rows bigint, seconds real)""")
        conn.execute(f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.load_state (
            table_name text PRIMARY KEY, version text, loaded_at timestamptz DEFAULT now())""")
        for path in sorted(gold_dir.glob("*.parquet")):
            t0 = time.time()
            n = None
            if incremental and path.stem in TAIL_TABLES:
                n = load_tail(conn, path, TAIL_TABLES[path.stem][0])
                print(f"  gold.{path.stem}: {'tail swapped' if n is not None else 'FULL reload (no matching state)'}")
            if n is None:
                n = load_table(conn, path)
            if path.stem in TAIL_TABLES:
                conn.execute("INSERT INTO gold.load_state (table_name, version) VALUES (%s, %s) ON CONFLICT"
                             " (table_name) DO UPDATE SET version = excluded.version, loaded_at = now()",
                             [path.stem, TAIL_TABLES[path.stem][1]])
            pg_rows = conn.execute(f"SELECT count(*) FROM {SCHEMA}.{path.stem}").fetchone()[0]
            secs = time.time() - t0
            conn.execute(f"INSERT INTO {SCHEMA}.load_runs (table_name, parquet_rows, pg_rows, seconds)"
                         " VALUES (%s, %s, %s, %s)", [path.stem, n, pg_rows, secs])
            report.append((path.stem, n, pg_rows, secs))
        conn.execute(views_sql.read_text(encoding="utf-8"))
        # Column descriptions (data dictionary) live next to views.sql; tables are new, so re-apply.
        conn.execute((views_sql.parent / "comments.sql").read_text(encoding="utf-8"))
    with psycopg.connect(**CONN, dbname=DBNAME, autocommit=True) as conn:
        conn.execute("ANALYZE")  # fresh planner statistics after a full reload
    return report

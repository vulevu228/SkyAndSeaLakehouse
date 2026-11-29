"""Gaps-and-islands on one hand-made ship: does a noisy stay become ONE port call?"""
from datetime import datetime, timedelta, timezone

import polars as pl

from skysea.gold.ais import find_stops, merge_stops


def positions(speeds, nav=5):
    t0 = datetime(2026, 9, 28, tzinfo=timezone.utc)
    n = len(speeds)
    return pl.DataFrame({
        "mmsi": ["211000001"] * n, "mmsi_kind": ["ship"] * n, "is_position_jump": [False] * n,
        "window_start": [t0 + timedelta(minutes=5 * i) for i in range(n)], "sog_knots": speeds,
        "nav_status": [nav] * n, "nav_status_label": ["moored"] * n, "latitude": [53.54] * n, "longitude": [9.97] * n,
    })


def test_moving_stopped_moving_gives_one_stop():
    # 1 h sailing, 2 h stopped, 1 h sailing (5-minute windows)
    stops = find_stops(positions([12.0] * 12 + [0.1] * 24 + [11.0] * 12))
    assert stops.height == 1
    assert stops["n_fixes"][0] == 24


def test_gps_drift_while_moored_does_not_split_the_stay():
    # moored ship drifting 0.7 kn now and then: under MOORED_DRIFT_KNOTS, still stopped
    assert find_stops(positions([12.0] * 6 + [0.1, 0.7, 0.2, 0.7] * 6 + [12.0] * 6)).height == 1


def test_short_bursts_merge_into_one_call():
    # stopped 1 h, 15 min of 3 kn (berth shift), stopped 1 h -> two stops, merged into one call
    stops = find_stops(positions([0.1] * 12 + [3.0] * 3 + [0.1] * 12, nav=0)).with_columns(
        locode=pl.lit("DEHAM"), port_name=pl.lit("Hamburg"), country=pl.lit("DE"), port_km=pl.lit(1.0))
    assert stops.height == 2
    calls = merge_stops(stops)
    assert calls.height == 1 and calls["n_stops_merged"][0] == 2


def test_gap_of_31_minutes_breaks_a_stop():
    # 1 h stopped, 31 min of NO data, 1 h stopped -> two stops (dt.total_minutes() would truncate to 30)
    p = positions([0.1] * 24)
    p = p.with_columns(pl.when(pl.int_range(pl.len()) >= 12).then(pl.col("window_start") + timedelta(minutes=26))
                       .otherwise(pl.col("window_start")).alias("window_start"))
    assert find_stops(p).height == 2


def test_stop_ending_at_a_collection_gap_is_truncated():
    # 2 h stopped, then NO data for 3 days (collector off), then 2 h stopped again
    from skysea.gold.ais import collection_gaps
    p = positions([0.1] * 48)
    p = p.with_columns(pl.when(pl.int_range(pl.len()) >= 24).then(pl.col("window_start") + timedelta(days=3))
                       .otherwise(pl.col("window_start")).alias("window_start"))
    gaps = collection_gaps(p["window_start"])
    assert len(gaps) == 1
    # data_start/end far away, so only the gap can make them truncated
    far = (datetime(2026, 9, 1, tzinfo=timezone.utc), datetime(2026, 12, 1, tzinfo=timezone.utc))
    stops = find_stops(p, *far, gaps=gaps).sort("arrival")
    assert stops.height == 2 and stops["is_truncated"].to_list() == [True, True]
    assert find_stops(p, *far).sort("arrival")["is_truncated"].to_list() == [False, False]  # old behaviour


def test_merge_gap_hours_comes_from_the_environment():
    import importlib, os
    import skysea.gold.ais as ais
    os.environ["SKYSEA_MERGE_GAP_HOURS"] = "6"
    try:
        assert importlib.reload(ais).MERGE_GAP_HOURS == 6
    finally:
        del os.environ["SKYSEA_MERGE_GAP_HOURS"]
        importlib.reload(ais)
    assert ais.MERGE_GAP_HOURS == 2  # default = frozen skysea build


def test_incremental_port_calls_equal_a_full_build():
    """update_port_calls (only each ship's tail recomputed) must give exactly the full result,
    whatever the cut: random stop/move blocks, stops across the cut, short stops, two ports."""
    import random
    from skysea.gold.ais import build_port_calls, port_cells, update_port_calls
    rnd = random.Random(3)
    t0 = datetime(2026, 9, 28, tzinfo=timezone.utc)
    rows = []
    for ship in range(6):
        t, i = t0, 0
        while t < t0 + timedelta(days=5):
            stopped, n = rnd.random() < 0.5, rnd.choice([3, 6, 13, 40, 150, 400])
            lat, lon = rnd.choice([(53.54, 9.97), (51.95, 4.14), (55.0, 5.0)])  # Hamburg, Rotterdam, sea
            for _ in range(n):
                if rnd.random() > 0.03:  # some windows missing
                    rows.append((f"21100000{ship}", t, 0.1 if stopped else 11.0, lat, lon))
                t += timedelta(minutes=5)
    p = pl.DataFrame(rows, schema=["mmsi", "window_start", "sog_knots", "latitude", "longitude"], orient="row").with_columns(
        mmsi_kind=pl.lit("ship"), is_position_jump=pl.lit(False), nav_status=pl.lit(5),
        nav_status_label=pl.lit("moored"), file_date=pl.col("window_start").dt.date())
    ports = pl.DataFrame({"locode": ["DEHAM", "NLRTM"], "country": ["DE", "NL"], "port_name": ["Hamburg", "Rotterdam"],
                          "port_lat": [53.54, 51.95], "port_lon": [9.97, 4.14], "dest_ships": [5, 9]})
    ships = pl.DataFrame({"mmsi": [f"21100000{s}" for s in range(6)], "ship_name": ["X"] * 6,
                          "ship_category": ["cargo"] * 6, "length_m": [100.0] * 6, "imo_valid": [True] * 6})
    cells = port_cells(ports)
    start, end = p["window_start"].min(), p["window_start"].max()
    full = build_port_calls(p, cells, ships, start, end, []).sort("mmsi", "arrival")
    assert full.height >= 15
    for hours in (30, 49, 71, 96, 110):
        cut = t0 + timedelta(hours=hours, minutes=rnd.randint(0, 59))
        old_p = p.filter(pl.col("window_start") < cut)
        old = build_port_calls(old_p, cells, ships, start, old_p["window_start"].max(), [])
        inc = update_port_calls(old, p.lazy(), cells, ships, old_p["window_start"].max(), start, end, [])
        assert inc.sort("mmsi", "arrival").equals(full), f"cut at {cut}"

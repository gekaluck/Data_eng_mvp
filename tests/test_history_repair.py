"""Tests for building a missed day's Bronze snapshot from history points (D054)."""

import io
from datetime import date, datetime, timezone

import pyarrow.parquet as pq
import pytest
from utils.bronze_snapshot import SNAPSHOT_SCHEMA, read_snapshot_provenance
from utils.history_repair import (
    MARKET_CAP_FIELDS,
    PRICE_FIELDS,
    HistoryPoint,
    build_repaired_rows,
    day_bounds_ms,
    history_params,
    point_nearest,
    rows_to_parquet,
    snapshot_instant,
)

DAY = date(2026, 12, 3)
START, END = day_bounds_ms(DAY)
FETCHED = datetime(2026, 12, 15, 18, 0, tzinfo=timezone.utc)
METADATA = {
    "bitcoin": {"symbol": "BTC", "name": "Bitcoin", "maxSupply": "21000000", "explorer": "https://x"},
    "tether": {"symbol": "USDT", "name": "Tether", "maxSupply": None, "explorer": None},
}
NEIGHBOURS = {"bitcoin": [55000.0, 53000.0], "tether": [1.0, 1.0]}


# The real neighbours of 2026-12-03: captured 12-02 21:53 and 12-04 01:20 UTC.
BEFORE = datetime(2026, 12, 2, 21, 53, 16, tzinfo=timezone.utc)
AFTER = datetime(2026, 12, 4, 1, 20, 48, tzinfo=timezone.utc)
INSTANT = snapshot_instant(BEFORE, AFTER, DAY)
T = int(INSTANT.timestamp() * 1000)
MIN = 60_000


def points(btc_price=54000.0):
    prices = {"bitcoin": HistoryPoint(T, btc_price), "tether": HistoryPoint(T, 1.0)}
    caps = {"bitcoin": HistoryPoint(T, 1.08e12), "tether": HistoryPoint(T, 1.7e11)}
    return prices, caps


def test_the_repair_instant_is_halfway_between_the_neighbouring_captures():
    assert INSTANT == datetime(2026, 12, 3, 11, 37, 2, tzinfo=timezone.utc)
    assert START <= T <= END


def test_neighbours_whose_midpoint_is_another_day_are_refused():
    with pytest.raises(ValueError, match="not on 2026-12-03"):
        snapshot_instant(BEFORE, BEFORE + (AFTER - BEFORE) * 3, DAY)


def test_history_params_ask_for_a_narrow_window_of_15_minute_points():
    params = history_params(INSTANT)
    assert params["interval"] == "m15"
    assert params["start"] == T - 30 * MIN and params["end"] == T + 30 * MIN


def test_the_point_nearest_the_instant_is_picked():
    payload = {"data": [
        {"time": T - 20 * MIN, "priceUsd": "1"},
        {"time": T + 4 * MIN, "priceUsd": "54000.5"},
        {"time": T + 19 * MIN, "priceUsd": "2"},
    ]}
    assert point_nearest(payload, INSTANT, PRICE_FIELDS) == HistoryPoint(T + 4 * MIN, 54000.5)


def test_a_whole_day_of_points_works_too():
    # The market-cap endpoint ignores `d1` and returns every 15 minutes of the day.
    payload = {"data": [{"time": START + i * 15 * MIN, "marketCapUsd": str(i)} for i in range(1, 96)]}
    assert point_nearest(payload, INSTANT, MARKET_CAP_FIELDS).time_ms == START + 46 * 15 * MIN


def test_market_cap_accepts_coincaps_field_spellings():
    payload = {"data": [{"time": T, "marketcapUsd": "123.4"}]}
    assert point_nearest(payload, INSTANT, MARKET_CAP_FIELDS).value == 123.4


@pytest.mark.parametrize(
    "data",
    [
        [],
        [{"time": START, "priceUsd": "58917.69"}],  # the d1 point: 00:00, hours away
        [{"time": T, "priceUsd": None}],
        [{"time": T, "priceUsd": "0"}],
    ],
)
def test_no_usable_point_near_the_instant_is_an_error(data):
    with pytest.raises(ValueError):
        point_nearest({"data": data}, INSTANT, PRICE_FIELDS)


def test_rows_are_ranked_by_market_cap_and_never_invent_missing_measures():
    prices, caps = points()

    rows = build_repaired_rows(DAY, prices, caps, METADATA, NEIGHBOURS, FETCHED)

    assert [(r["id"], r["rank"]) for r in rows] == [("bitcoin", "1"), ("tether", "2")]
    btc = rows[0]
    assert float(btc["supply"]) == pytest.approx(1.08e12 / 54000.0)
    assert btc["symbol"] == "BTC" and btc["maxSupply"] == "21000000"  # metadata kept, not nulled
    # The history endpoints don't return these; a repaired day leaves them empty (I11).
    assert btc["volumeUsd24Hr"] is None
    assert btc["changePercent24Hr"] is None
    assert btc["vwap24Hr"] is None


def test_a_partial_day_is_refused():
    prices, caps = points()
    del caps["tether"]
    with pytest.raises(ValueError, match="partial day"):
        build_repaired_rows(DAY, prices, caps, METADATA, NEIGHBOURS, FETCHED)


def test_a_price_far_from_both_neighbours_is_refused():
    prices, caps = points(btc_price=90000.0)  # +67% against a ~54k neighbourhood
    with pytest.raises(ValueError, match="neighbours"):
        build_repaired_rows(DAY, prices, caps, METADATA, NEIGHBOURS, FETCHED)


def test_parquet_has_the_captured_schema_and_honest_provenance():
    prices, caps = points()
    body = rows_to_parquet(build_repaired_rows(DAY, prices, caps, METADATA, NEIGHBOURS, FETCHED))

    table = pq.read_table(io.BytesIO(body))
    assert table.schema.equals(SNAPSHOT_SCHEMA, check_metadata=False)
    provenance = read_snapshot_provenance(body, DAY)
    assert provenance.api_timestamp_ms == T  # the history point's own time
    assert provenance.fetched_at_utc == FETCHED  # when the repair really fetched it

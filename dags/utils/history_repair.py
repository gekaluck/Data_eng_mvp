"""Build one missing day's Bronze snapshot from CoinCap's history endpoints (D054).

This is the pure part of `scripts/repair_day_from_history.py`: no network, no S3, so
it is tested directly. It exists for the rare day the capture missed entirely (2026-12-03,
I35). It is not a backfill tool: D032 still holds for the 87-day gap.

A repaired day is deliberately lower fidelity than a captured one, and says so:

- `priceUsd` and `marketCapUsd` are the history points nearest one instant: halfway
  between the two neighbouring captures' fetch times. A captured day is a point-in-time
  price, so the repaired one is too, spaced evenly between its neighbours. The `d1`
  history point is not used: it is the price at 00:00 UTC, which sits right next to a
  late capture of the day before and would push the whole day's move onto the day after.
- `volumeUsd24Hr`, `changePercent24Hr` and `vwap24Hr` are null. The history endpoints
  don't return them (D024), and inventing them would be the I11 mistake.
- `supply` is market cap / price for that day. `rank` is the day's market-cap order.
- `symbol`, `name`, `maxSupply` and `explorer` are copied from a neighbouring captured
  day, because Silver upserts coin metadata from every day it processes and a null
  there would overwrite good values.
- `api_timestamp_ms` is the history point's own timestamp and `fetched_at_utc` is the
  real time of the repair, so the provenance audit (D033) shows it was fetched late.
"""

from __future__ import annotations

import io
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq
from utils.bronze_snapshot import (
    API_TIMESTAMP_COLUMN,
    FETCHED_AT_COLUMN,
    SNAPSHOT_SCHEMA,
)

# A history price further than this from the mean of the two neighbouring captured
# days is treated as wrong data (a bad point, a different asset), not a real move.
# The largest one-day move in the captured history is well under this.
MAX_NEIGHBOUR_DEVIATION = 0.35

METADATA_FIELDS = ("symbol", "name", "maxSupply", "explorer")


def day_bounds_ms(target_date: date) -> tuple[int, int]:
    """[start, end] of a UTC day in unix milliseconds, both inclusive."""
    start = datetime(target_date.year, target_date.month, target_date.day, tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    return int(start.timestamp() * 1000), int(end.timestamp() * 1000) - 1


# History points are 15 minutes apart. Ask for half an hour either side of the instant
# (a few points, little data, so few credits) and accept the nearest within 20 minutes.
WINDOW = timedelta(minutes=30)
MAX_POINT_DISTANCE = timedelta(minutes=20)


def snapshot_instant(before_fetched: datetime, after_fetched: datetime, target_date: date) -> datetime:
    """Halfway between the neighbouring captures; it must fall on the missing day."""
    instant = before_fetched + (after_fetched - before_fetched) / 2
    start_ms, end_ms = day_bounds_ms(target_date)
    if not start_ms <= instant.timestamp() * 1000 <= end_ms:
        raise ValueError(f"Midpoint {instant.isoformat()} of the neighbours is not on {target_date}")
    return instant


def history_params(instant: datetime) -> dict[str, int | str]:
    """Query parameters for 15-minute history points around `instant`."""
    return {
        "interval": "m15",
        "start": int((instant - WINDOW).timestamp() * 1000),
        "end": int((instant + WINDOW).timestamp() * 1000),
    }


@dataclass(frozen=True)
class HistoryPoint:
    time_ms: int
    value: float


def _value(point: Mapping, names: Sequence[str]) -> float | None:
    for name in names:
        if point.get(name) is not None:
            return float(point[name])
    return None


def point_nearest(payload: Mapping, instant: datetime, value_fields: Sequence[str]) -> HistoryPoint:
    """The history point closest to `instant`, if one is within MAX_POINT_DISTANCE."""
    points = payload.get("data") if isinstance(payload, Mapping) else payload
    if not isinstance(points, list):
        raise TypeError(f"Unexpected history payload shape: {type(points).__name__}")
    target_ms = instant.timestamp() * 1000
    valued = [(p, _value(p, value_fields)) for p in points]
    valued = [(p, v) for p, v in valued if v is not None and v > 0]
    if not valued:
        raise ValueError(f"No positive {value_fields[0]} among {len(points)} points")
    point, value = min(valued, key=lambda pv: abs(int(pv[0]["time"]) - target_ms))
    distance_ms = abs(int(point["time"]) - target_ms)
    if distance_ms > MAX_POINT_DISTANCE.total_seconds() * 1000:
        raise ValueError(
            f"Nearest point is {distance_ms / 60000:.0f} min from {instant.isoformat()}; "
            f"more than {MAX_POINT_DISTANCE}"
        )
    return HistoryPoint(time_ms=int(point["time"]), value=value)


PRICE_FIELDS = ("priceUsd",)
MARKET_CAP_FIELDS = ("marketCapUsd", "marketcapUsd", "marketCap", "marketcap")


def build_repaired_rows(
    target_date: date,
    prices: Mapping[str, HistoryPoint],
    market_caps: Mapping[str, HistoryPoint],
    metadata: Mapping[str, Mapping],
    neighbour_prices: Mapping[str, Sequence[float]],
    fetched_at: datetime,
) -> list[dict]:
    """Bronze rows for `target_date`, one per coin in `metadata`, ranked by market cap.

    `target_date` only labels errors; the points were already chosen for that day.
    """
    coins = sorted(metadata)
    missing = [c for c in coins if c not in prices or c not in market_caps]
    if missing:
        raise ValueError(f"No history for {missing}; refusing to write a partial day")

    for coin in coins:
        around = [p for p in neighbour_prices.get(coin, ()) if p]
        if not around:
            raise ValueError(f"{coin}: no neighbouring captured price to check against")
        mean = sum(around) / len(around)
        if abs(prices[coin].value / mean - 1) > MAX_NEIGHBOUR_DEVIATION:
            raise ValueError(
                f"{coin}: history price {prices[coin].value} is more than "
                f"{MAX_NEIGHBOUR_DEVIATION:.0%} from its neighbours' {around}"
            )

    by_cap = sorted(coins, key=lambda c: market_caps[c].value, reverse=True)
    rows = []
    for rank, coin in enumerate(by_cap, start=1):
        price = prices[coin].value
        market_cap = market_caps[coin].value
        rows.append(
            {
                "id": coin,
                "rank": str(rank),
                **{field: metadata[coin].get(field) for field in METADATA_FIELDS},
                "supply": repr(market_cap / price),
                "marketCapUsd": repr(market_cap),
                "volumeUsd24Hr": None,
                "priceUsd": repr(price),
                "changePercent24Hr": None,
                "vwap24Hr": None,
                API_TIMESTAMP_COLUMN: prices[coin].time_ms,
                FETCHED_AT_COLUMN: fetched_at,
            }
        )
    return rows


def rows_to_parquet(rows: list[dict]) -> bytes:
    """Serialize rows with exactly the captured snapshot's columns and types."""
    table = pa.Table.from_pylist(rows, schema=SNAPSHOT_SCHEMA)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    return buffer.getvalue()

"""Fixed, reviewed queries behind the web UI's Market page (D052).

These views never involve a model. Each is a constant SQL string (plus one validated
window size and, for the coin trend, one validated coin id), sent through the same
governed MCP `execute_query` the agent uses. So they keep the read-only allow-list,
row/scan/time caps and the query audit, and the agent service still never talks to
Trino directly.

Every query is shaped to stay under the 500-row cap at the longest window: one row per
coin, or one row per day. "Last N days" is anchored on the latest snapshot date in the
data, not today's date, because the pipeline can lag the calendar by a day or more.
"""

import re
import uuid
from datetime import date
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

from ai_agent.agent_service.mcp_tools import ToolGateway
from ai_agent.mcp_server.query_executor import ExecutedQuery

WindowDays = Literal[1, 14, 60, 180]
WINDOW_DAYS: tuple[int, ...] = (1, 14, 60, 180)
MAX_VIEW_ROWS = 500
VIEW_PROFILE = "thorough"  # ten budgeted calls per page load; Market uses three
# CoinCap ids are lowercase slugs ("bitcoin", "binance-coin"). Anything else is refused
# before it gets near SQL, so the one interpolated value can't carry a quote.
COIN_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")

_SNAPSHOT = "gold.crypto_dbt.daily_snapshot"
_RANK_CHANGE = "gold.crypto_dbt.mc_rank_change"
_WEEKLY = "gold.crypto_dbt.weekly_roll_avg"
_ANCHOR = f"anchor AS (SELECT max(snapshot_date) AS d FROM {_SNAPSHOT})"
# The coins in the latest snapshot. Repaired July days hold 25 coins and the top-20 set
# drifts over time, so window-wide aggregates are restricted to this one set; otherwise
# a "total market cap" line jumps whenever the universe changes.
_UNIVERSE = (
    f"universe AS (SELECT s.coin_id FROM {_SNAPSHOT} s "
    "JOIN anchor a ON s.snapshot_date = a.d)"
)


class ViewTable(BaseModel):
    """One query's result, shaped like the agent envelope's evidence fields."""

    model_config = ConfigDict(frozen=True)

    columns: tuple[str, ...]
    rows: tuple[tuple[Any, ...], ...]
    truncated: bool = False


class MarketView(BaseModel):
    """Everything the Market page draws for one window."""

    model_config = ConfigDict(frozen=True)

    window_days: int
    anchor_date: str | None
    window_start: str | None
    latest: ViewTable
    change: ViewTable | None  # per-coin change across the window; None for 1 day
    market_trend: ViewTable | None  # one row per day; None for 1 day
    caveats: tuple[str, ...]
    request_id: str


class CoinTrendView(BaseModel):
    """One coin's daily price across a window."""

    model_config = ConfigDict(frozen=True)

    coin_id: str
    window_days: int
    trend: ViewTable
    caveats: tuple[str, ...]
    request_id: str


def validate_window(days: int) -> int:
    if days not in WINDOW_DAYS:
        raise ValueError(f"window must be one of {WINDOW_DAYS} days")
    return days


def validate_coin_id(coin_id: str) -> str:
    if not COIN_ID_PATTERN.fullmatch(coin_id):
        raise ValueError("coin must be a lowercase CoinCap id such as 'bitcoin'")
    return coin_id


def _window_filter(days: int) -> str:
    # Inclusive: a 14-day window is the anchor date and the 13 days before it.
    return f"s.snapshot_date BETWEEN date_add('day', -{days - 1}, a.d) AND a.d"


def latest_sql() -> str:
    """Latest coins, rank movement and the stored rolling volume for the same date."""
    return f"""WITH {_ANCHOR}
SELECT s.snapshot_date, s.coin_id, s.coin_rank, s.symbol, s.name, s.price_usd,
       s.price_change_pct, s.market_cap_usd, s.volume_usd_24hr,
       r.mc_rank_diff_14d, r.mc_rank_diff_30d, w.wkly_roll_avg_volume
FROM {_SNAPSHOT} s
JOIN anchor a ON s.snapshot_date = a.d
LEFT JOIN {_RANK_CHANGE} r
  ON r.coin_id = s.coin_id AND r.snapshot_date = s.snapshot_date
LEFT JOIN {_WEEKLY} w
  ON w.coin_id = s.coin_id AND w.snapshot_date = s.snapshot_date
ORDER BY s.coin_rank"""


def window_change_sql(days: int) -> str:
    """Per coin: first and last price inside the window, and the % change between.

    First means the first date *with data* in the window, which is later than the
    window start after a gap; the result says which date, so the UI can show it.
    """
    days = validate_window(days)
    return f"""WITH {_ANCHOR}, {_UNIVERSE},
w AS (
  SELECT s.coin_id, s.symbol, s.name, s.snapshot_date, s.price_usd
  FROM {_SNAPSHOT} s CROSS JOIN anchor a
  WHERE {_window_filter(days)}
    AND s.coin_id IN (SELECT coin_id FROM universe)
)
SELECT coin_id,
       max_by(symbol, snapshot_date) AS symbol,
       max_by(name, snapshot_date) AS name,
       min(snapshot_date) AS first_date,
       min_by(price_usd, snapshot_date) AS first_price,
       max(snapshot_date) AS last_date,
       max_by(price_usd, snapshot_date) AS last_price,
       (max_by(price_usd, snapshot_date) / min_by(price_usd, snapshot_date) - 1) * 100
         AS change_pct
FROM w
GROUP BY coin_id
ORDER BY change_pct DESC"""


def market_trend_sql(days: int) -> str:
    """Total market cap of the latest snapshot's coins, one row per date with data.

    `same_coins_latest_cap_usd` is what the coins reporting on that date are worth in the
    latest snapshot. Dividing it by `market_cap_usd` compares the same coins on both dates,
    so a day with 19 of today's 20 coins is still a fair starting point (D068).
    """
    days = validate_window(days)
    return f"""WITH {_ANCHOR}, {_UNIVERSE},
latest AS (
  SELECT s.coin_id, s.market_cap_usd
  FROM {_SNAPSHOT} s JOIN anchor a ON s.snapshot_date = a.d
)
SELECT s.snapshot_date,
       sum(s.market_cap_usd) AS market_cap_usd,
       count(s.market_cap_usd) AS coins,
       sum(CASE WHEN s.market_cap_usd IS NOT NULL THEN l.market_cap_usd END)
         AS same_coins_latest_cap_usd
FROM {_SNAPSHOT} s CROSS JOIN anchor a
JOIN latest l ON l.coin_id = s.coin_id
WHERE {_window_filter(days)}
  AND s.coin_id IN (SELECT coin_id FROM universe)
GROUP BY s.snapshot_date
ORDER BY s.snapshot_date"""


def coin_trend_sql(coin_id: str, days: int) -> str:
    """Keep Gold's rolling price even at the window edge and after coverage gaps."""
    coin_id = validate_coin_id(coin_id)
    days = validate_window(days)
    return f"""WITH {_ANCHOR}
SELECT s.snapshot_date, s.symbol, s.name, s.price_usd, s.market_cap_usd,
       w.wkly_roll_avg_price
FROM {_SNAPSHOT} s CROSS JOIN anchor a
LEFT JOIN {_WEEKLY} w
  ON w.coin_id = s.coin_id AND w.snapshot_date = s.snapshot_date
WHERE s.coin_id = '{coin_id}'
  AND {_window_filter(days)}
ORDER BY s.snapshot_date"""


def _table(result: ExecutedQuery) -> ViewTable:
    return ViewTable(columns=result.columns, rows=result.rows, truncated=result.truncated)


def _caveats(*results: ExecutedQuery | None) -> tuple[str, ...]:
    seen: list[str] = []
    for result in results:
        for caveat in result.caveats if result else ():
            if caveat not in seen:
                seen.append(caveat)
    return tuple(seen)


def _anchor_and_start(latest: ExecutedQuery, days: int) -> tuple[str | None, str | None]:
    if not latest.rows:
        return None, None
    anchor = date.fromisoformat(str(latest.rows[0][latest.columns.index("snapshot_date")]))
    start = date.fromordinal(anchor.toordinal() - (days - 1))
    return anchor.isoformat(), start.isoformat()


def _request_id(view: str) -> str:
    # One budgeted id per page load; the audit log can tell UI views from agent questions.
    return f"ui-view-{view}-{uuid.uuid4().hex[:12]}"


class MarketViews:
    """Runs the fixed Market queries through one MCP session per page load."""

    def __init__(self, gateway: ToolGateway) -> None:
        self._gateway = gateway

    async def market(self, days: int) -> MarketView:
        days = validate_window(days)
        request_id = _request_id("market")
        async with self._gateway.session() as tools:

            async def run(sql: str) -> ExecutedQuery:
                return await tools.execute_query(
                    sql, request_id=request_id, profile=VIEW_PROFILE, max_rows=MAX_VIEW_ROWS
                )

            latest = await run(latest_sql())
            change = await run(window_change_sql(days)) if days > 1 else None
            trend = await run(market_trend_sql(days)) if days > 1 else None

        anchor, start = _anchor_and_start(latest, days)
        return MarketView(
            window_days=days,
            anchor_date=anchor,
            window_start=start,
            latest=_table(latest),
            change=_table(change) if change else None,
            market_trend=_table(trend) if trend else None,
            caveats=_caveats(latest, change, trend),
            request_id=request_id,
        )

    async def coin_trend(self, coin_id: str, days: int) -> CoinTrendView:
        coin_id = validate_coin_id(coin_id)
        days = validate_window(days)
        request_id = _request_id("coin")
        async with self._gateway.session() as tools:
            trend = await tools.execute_query(
                coin_trend_sql(coin_id, days),
                request_id=request_id,
                profile=VIEW_PROFILE,
                max_rows=MAX_VIEW_ROWS,
            )
        return CoinTrendView(
            coin_id=coin_id,
            window_days=days,
            trend=_table(trend),
            caveats=_caveats(trend),
            request_id=request_id,
        )

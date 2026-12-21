"""Tests for the fixed Market-page views (D052)."""

import asyncio
import builtins
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from ai_agent.agent_service.app import create_app
from ai_agent.agent_service.mcp_tools import ToolCallError
from ai_agent.agent_service.views import (
    MAX_VIEW_ROWS,
    VIEW_PROFILE,
    WINDOW_DAYS,
    MarketViews,
    coin_trend_sql,
    latest_sql,
    market_trend_sql,
    validate_coin_id,
    window_change_sql,
)
from ai_agent.mcp_server.allow_list import TableAllowList
from ai_agent.mcp_server.query_executor import ExecutedQuery, QueryExecutionStats
from ai_agent.mcp_server.sql_validator import validate_sql

REPO_ROOT = Path(__file__).resolve().parents[2]
ALLOW_LIST = REPO_ROOT / "config" / "ai-agent" / "allowed-tables.json"


def executed(columns, rows):
    return ExecutedQuery(
        columns=columns,
        rows=rows,
        truncated=False,
        tables=("gold.crypto_dbt.daily_snapshot",),
        stats=QueryExecutionStats(rows_read=1, bytes_read=1, elapsed_ms=1),
        query_id="q",
        caveats=("Gold history is sparse.",),
    )


LATEST = executed(
    ("snapshot_date", "coin_id", "coin_rank", "symbol", "name", "price_usd",
     "volume_usd_24hr", "wkly_roll_avg_volume"),
    (("2026-12-14", "bitcoin", 1, "BTC", "Bitcoin", 46839.06, 125.0, 100.0),),
)
COIN_TREND = executed(
    ("snapshot_date", "price_usd", "wkly_roll_avg_price"),
    (("2026-12-11", 41000.0, None), ("2026-12-14", 46839.06, 43999.0)),
)
CHANGE = executed(("coin_id", "change_pct"), (("bitcoin", -22.9),))
TREND = executed(("snapshot_date", "market_cap_usd", "coins"), (("2026-12-14", 1.6e12, 20),))


class FakeTools:
    def __init__(self, error=None):
        self.calls = []
        self.error = error

    async def execute_query(self, sql, *, request_id, profile, max_rows):
        self.calls.append({"sql": sql, "request_id": request_id, "profile": profile,
                           "max_rows": max_rows})
        if self.error:
            raise self.error
        if "max_by" in sql:
            return CHANGE
        if "sum(s.market_cap_usd)" in sql:
            return TREND
        if "wkly_roll_avg_price" in sql:
            return COIN_TREND
        return LATEST


class FakeGateway:
    def __init__(self, tools):
        self.tools = tools

    @asynccontextmanager
    async def session(self):
        yield self.tools


# --- the SQL itself -------------------------------------------------------------------


@pytest.mark.parametrize("days", WINDOW_DAYS)
def test_every_fixed_query_passes_the_real_guardrail(days):
    """The same validator MCP runs: read-only SELECT over allow-listed tables only."""
    allow_list = TableAllowList.from_file(ALLOW_LIST)
    queries = [latest_sql(), coin_trend_sql("binance-coin", days)]
    if days > 1:
        queries += [window_change_sql(days), market_trend_sql(days)]
    for sql in queries:
        validated = validate_sql(sql, allow_list)
        assert validated.tables  # it read real tables, all of them allow-listed


def test_window_bounds_are_inclusive_and_anchored_on_the_latest_snapshot():
    sql = window_change_sql(14)
    assert "max(snapshot_date)" in sql  # anchored on data, not on today's date
    assert "date_add('day', -13, a.d) AND a.d" in sql  # 14 days including the anchor


def test_window_aggregates_use_one_coin_universe():
    # Repaired days hold 25 coins; summing across a changing set would jump.
    for sql in (window_change_sql(60), market_trend_sql(60)):
        assert "coin_id IN (SELECT coin_id FROM universe)" in sql


def test_market_trend_carries_a_same_coins_baseline():
    sql = market_trend_sql(60)
    assert "AS same_coins_latest_cap_usd" in sql
    # A row without a cap must not count as reporting, nor add to only one side.
    assert "count(s.market_cap_usd) AS coins" in sql
    assert "CASE WHEN s.market_cap_usd IS NOT NULL THEN l.market_cap_usd END" in sql


@pytest.mark.parametrize("days", [0, 7, 30, 365, -1])
def test_only_the_four_offered_windows_are_accepted(days):
    with pytest.raises(ValueError):
        window_change_sql(days)


@pytest.mark.parametrize(
    "coin", ["Bitcoin", "bit'coin", "btc; DROP TABLE x", "", "-btc", "a" * 65, "bit coin"]
)
def test_coin_ids_that_could_escape_the_literal_are_refused(coin):
    with pytest.raises(ValueError):
        validate_coin_id(coin)


def test_coin_id_is_the_only_interpolated_value():
    assert "s.coin_id = 'binance-coin'" in coin_trend_sql("binance-coin", 60)


def test_rolling_values_are_optional_and_match_the_snapshot_and_coin():
    for sql in (latest_sql(), coin_trend_sql("bitcoin", 180)):
        assert "LEFT JOIN gold.crypto_dbt.weekly_roll_avg w" in sql
        assert "w.coin_id = s.coin_id AND w.snapshot_date = s.snapshot_date" in sql
        assert "avg(" not in sql.lower()
    assert "w.wkly_roll_avg_volume" in latest_sql()
    assert "w.wkly_roll_avg_price" in coin_trend_sql("bitcoin", 14)


# --- running the views ----------------------------------------------------------------


def test_market_view_runs_three_queries_under_one_budgeted_request():
    tools = FakeTools()

    view = asyncio.run(MarketViews(FakeGateway(tools)).market(60))

    assert len(tools.calls) == 3
    assert {call["request_id"] for call in tools.calls} == {view.request_id}
    assert view.request_id.startswith("ui-view-market-")
    assert all(call["profile"] == VIEW_PROFILE for call in tools.calls)
    assert all(call["max_rows"] == MAX_VIEW_ROWS for call in tools.calls)
    assert view.anchor_date == "2026-12-14"
    assert view.window_start == "2026-10-16"  # 60 days including the anchor
    assert view.change.rows == (("bitcoin", -22.9),)
    assert view.caveats == ("Gold history is sparse.",)  # deduplicated across queries


def test_latest_day_window_skips_the_window_queries():
    tools = FakeTools()

    view = asyncio.run(MarketViews(FakeGateway(tools)).market(1))

    assert len(tools.calls) == 1
    assert view.change is None and view.market_trend is None
    assert view.window_start == view.anchor_date
    assert view.latest.rows[0][view.latest.columns.index("wkly_roll_avg_volume")] == 100.0


# --- HTTP -----------------------------------------------------------------------------


class NoAgent:
    async def answer(self, request):  # pragma: no cover - views tests never ask
        raise AssertionError


def get(app, path):
    async def go():
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://127.0.0.1:8010"
        ) as client:
            return await client.get(path)

    return asyncio.run(go())


def test_market_endpoint_returns_the_view():
    app = create_app(NoAgent(), views=MarketViews(FakeGateway(FakeTools())))

    response = get(app, "/v1/views/market?window=14")

    assert response.status_code == 200
    payload = response.json()
    assert payload["window_days"] == 14
    assert payload["latest"]["rows"][0][3] == "BTC"


def test_coin_endpoint_preserves_nulls_and_gold_average_after_a_gap_in_one_call():
    tools = FakeTools()
    app = create_app(NoAgent(), views=MarketViews(FakeGateway(tools)))

    response = get(app, "/v1/views/coin?coin=bitcoin&window=14")

    assert response.status_code == 200
    assert len(tools.calls) == 1
    trend = response.json()["trend"]
    assert trend["columns"][-1] == "wkly_roll_avg_price"
    assert trend["rows"] == [["2026-12-11", 41000.0, None], ["2026-12-14", 46839.06, 43999.0]]


@pytest.mark.parametrize(
    "path", ["/v1/views/market?window=30", "/v1/views/coin?coin=Bit'coin&window=14"]
)
def test_bad_view_input_is_a_422_before_any_query(path):
    tools = FakeTools()
    app = create_app(NoAgent(), views=MarketViews(FakeGateway(tools)))

    assert get(app, path).status_code == 422
    assert tools.calls == []


@pytest.mark.parametrize(
    "error",
    [
        ToolCallError("SCAN_LIMIT_EXCEEDED", "too big"),
        # The MCP client can wrap the real error in an exception group (ruff's target
        # version predates the builtin, hence builtins.).
        builtins.ExceptionGroup("session", [ToolCallError("ENGINE_ERROR", "Trino down")]),
    ],
)
def test_mcp_failures_become_a_503_with_the_reason(error):
    app = create_app(NoAgent(), views=MarketViews(FakeGateway(FakeTools(error=error))))

    response = get(app, "/v1/views/coin?coin=bitcoin&window=60")

    assert response.status_code == 503
    assert "refused or failed" in response.json()["detail"]


def test_unreachable_mcp_is_a_503_naming_the_endpoint():
    app = create_app(
        NoAgent(), views=MarketViews(FakeGateway(FakeTools(error=OSError("refused"))))
    )

    response = get(app, "/v1/views/market?window=14")

    assert response.status_code == 503
    assert "Couldn't reach the MCP data service" in response.json()["detail"]

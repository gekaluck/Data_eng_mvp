"""Tests for the fixed Data health view (D055)."""

import asyncio
import re
from contextlib import asynccontextmanager
from datetime import date
from itertools import pairwise
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from ai_agent.agent_service.app import create_app
from ai_agent.agent_service.health import (
    KNOWN_GAPS,
    PARTIAL_NOTES,
    PENDING_NOTE,
    REDUCED_NOTE,
    UNEXPLAINED_NOTE,
    HealthViews,
    build_runs,
    explain_missing,
    freshness,
    latest_day_sql,
    runs_sql,
)
from ai_agent.agent_service.mcp_tools import ToolCallError
from ai_agent.agent_service.views import MAX_VIEW_ROWS, VIEW_PROFILE
from ai_agent.mcp_server.allow_list import TableAllowList
from ai_agent.mcp_server.query_executor import ExecutedQuery, QueryExecutionStats
from ai_agent.mcp_server.sql_validator import validate_sql

REPO_ROOT = Path(__file__).resolve().parents[2]
ALLOW_LIST = REPO_ROOT / "config" / "ai-agent" / "allowed-tables.json"
RUN_COLUMNS = ("kind", "reason", "start_date", "end_date", "days")


def executed(columns, rows, truncated=False):
    return ExecutedQuery(
        columns=columns,
        rows=rows,
        truncated=truncated,
        tables=("gold.crypto_dbt.data_availability_daily",),
        stats=QueryExecutionStats(rows_read=1, bytes_read=1, elapsed_ms=1),
        query_id="q",
        caveats=("Gold history is sparse.",),
    )


def run_row(kind, start, end, days, reason=""):
    return dict(zip(RUN_COLUMNS, (kind, reason, start, end, days), strict=True))


LATEST = executed(
    (
        "snapshot_date", "expected_asset_count", "silver_row_count", "volume_row_count",
        "daily_snapshot_row_count", "rank_change_row_count", "weekly_average_row_count",
        "built_through",
    ),
    (("2026-12-14", 20, 20, 20, 20, 20, 20, "2026-12-15"),),
)
RUNS = executed(
    RUN_COLUMNS,
    (
        ("complete", "", "2026-03-01", "2026-03-14", 14),
        ("missing", "silver_missing", "2026-03-15", "2026-03-18", 4),
        ("complete", "", "2026-03-19", "2026-12-02", 259),
        ("reduced", "", "2026-12-03", "2026-12-03", 1),
        ("complete", "", "2026-12-04", "2026-12-14", 11),
        ("missing", "silver_missing", "2026-12-15", "2026-12-15", 1),
    ),
)


class FakeTools:
    def __init__(self, latest=LATEST, runs=RUNS, error=None):
        self.calls = []
        self.latest, self.runs, self.error = latest, runs, error

    async def execute_query(self, sql, *, request_id, profile, max_rows):
        self.calls.append({"sql": sql, "request_id": request_id, "profile": profile,
                           "max_rows": max_rows})
        if self.error:
            raise self.error
        return self.runs if "row_number()" in sql else self.latest


class FakeGateway:
    def __init__(self, tools):
        self.tools = tools

    @asynccontextmanager
    async def session(self):
        yield self.tools


def views(tools, today=date(2026, 12, 15)):
    return HealthViews(FakeGateway(tools), today=lambda: today)


# --- the SQL itself -------------------------------------------------------------------


def test_both_queries_pass_the_real_guardrail():
    """The same validator MCP runs: read-only SELECT over allow-listed tables only."""
    allow_list = TableAllowList.from_file(ALLOW_LIST)
    for sql in (runs_sql(), latest_day_sql()):
        validated = validate_sql(sql, allow_list)
        assert validated.tables == ("gold.crypto_dbt.data_availability_daily",)


def test_runs_query_returns_runs_not_days():
    # One row per day would pass the 500-row cap in 2027; runs stay a handful.
    sql = runs_sql()
    assert "GROUP BY kind, reason, grp" in sql
    assert "PARTITION BY kind, reason" in sql


def test_an_available_day_without_volume_counts_as_reduced():
    assert "volume_row_count < silver_row_count" in runs_sql()


# --- turning runs into a story --------------------------------------------------------


def test_known_gaps_are_explained_with_their_reference():
    runs = build_runs([run_row("missing", "2026-04-08", "2026-07-03", 87, "silver_missing")],
                      built_through=date(2026, 12, 15))

    assert runs[0].kind == "missing"
    assert runs[0].explained
    assert runs[0].ref == "D032"


def test_a_new_hole_is_unexplained():
    runs = build_runs([run_row("missing", "2026-11-20", "2026-11-21", 2, "silver_missing"),
                       run_row("complete", "2026-11-22", "2026-12-15", 24)],
                      built_through=date(2026, 12, 15))

    assert not runs[0].explained
    assert runs[0].note == UNEXPLAINED_NOTE
    assert runs[0].ref is None


def test_a_run_reaching_past_a_known_gap_is_not_explained_by_it():
    # 03-14 had data; if it went missing too, the stretch is no longer the known one.
    assert explain_missing(date(2026, 3, 14), date(2026, 3, 18)) is None
    assert explain_missing(date(2026, 3, 15), date(2026, 3, 18)).ref == "D032"


def test_known_gaps_do_not_overlap_and_each_cites_a_log_entry():
    ordered = sorted(KNOWN_GAPS, key=lambda g: g.start)
    for earlier, later in pairwise(ordered):
        assert earlier.end < later.start
    for gap in KNOWN_GAPS:
        assert gap.start <= gap.end
        assert gap.ref[0] in "DI" and gap.ref[1:].isdigit()


def test_trailing_missing_days_up_to_the_build_date_are_pending():
    rows = [run_row("complete", "2026-12-01", "2026-12-14", 14),
            run_row("missing", "2026-12-15", "2026-12-15", 1, "silver_missing")]

    runs = build_runs(rows, built_through=date(2026, 12, 15))

    assert runs[-1].kind == "pending"
    assert runs[-1].note == PENDING_NOTE
    assert runs[-1].explained


def test_a_missing_run_in_the_middle_is_never_pending():
    rows = [run_row("missing", "2026-11-30", "2026-11-30", 1, "silver_missing"),
            run_row("complete", "2026-12-01", "2026-12-15", 15)]

    runs = build_runs(rows, built_through=date(2026, 12, 15))

    assert runs[0].kind == "missing"


def test_reduced_and_partial_runs_carry_their_meaning():
    rows = [run_row("reduced", "2026-12-03", "2026-12-03", 1),
            run_row("partial", "2026-12-04", "2026-12-04", 1, "silver_below_expected_count")]

    reduced, partial = build_runs(rows, built_through=date(2026, 12, 15))

    assert reduced.note == REDUCED_NOTE and reduced.explained
    assert partial.reason == "silver_below_expected_count"
    assert partial.note == "Silver holds fewer coins than expected."
    assert not partial.explained  # a short layer always needs a look


def test_every_partial_reason_in_the_dbt_model_has_a_plain_note():
    model = (REPO_ROOT / "dbt" / "models" / "gold" / "data_availability_daily.sql").read_text()
    reasons = model[model.index("end as availability_status"):]
    codes = set(re.findall(r"then '([a-z_]+)'", reasons)) - {"silver_missing"}
    assert codes == set(PARTIAL_NOTES)


@pytest.mark.parametrize(
    ("lag", "expected"),
    [(None, "empty"), (0, "current"), (1, "current"), (2, "behind"), (3, "stale"), (40, "stale")],
)
def test_freshness_allows_one_day_of_lag(lag, expected):
    # The capture runs once a UTC day and can start hours late, so a day behind is normal.
    assert freshness(lag) == expected


# --- running the view -----------------------------------------------------------------


def test_health_view_runs_two_queries_under_one_budgeted_request():
    tools = FakeTools()

    view = asyncio.run(views(tools).health())

    assert len(tools.calls) == 2
    assert {call["request_id"] for call in tools.calls} == {view.request_id}
    assert view.request_id.startswith("ui-view-health-")
    assert all(call["profile"] == VIEW_PROFILE for call in tools.calls)
    assert all(call["max_rows"] == MAX_VIEW_ROWS for call in tools.calls)
    assert view.latest_date == "2026-12-14"
    assert view.built_through == "2026-12-15"
    assert view.lag_days == 1
    assert view.freshness == "current"
    assert view.first_date == "2026-03-01"
    assert view.latest_day.silver == 20
    assert [run.kind for run in view.runs] == [
        "complete", "missing", "complete", "reduced", "complete", "pending"
    ]
    assert view.totals == {"complete": 284, "missing": 4, "reduced": 1, "pending": 1}
    assert view.caveats == ("Gold history is sparse.",)


def test_lag_is_measured_from_today_not_from_the_build_date():
    view = asyncio.run(views(FakeTools(), today=date(2026, 12, 18)).health())

    assert view.lag_days == 4
    assert view.freshness == "stale"


def test_an_empty_table_is_reported_as_empty():
    empty_latest = executed(LATEST.columns, ())
    empty_runs = executed(RUN_COLUMNS, ())

    view = asyncio.run(views(FakeTools(latest=empty_latest, runs=empty_runs)).health())

    assert view.freshness == "empty"
    assert view.latest_date is None and view.latest_day is None
    assert view.runs == () and view.first_date is None


def test_truncated_runs_are_flagged():
    runs = executed(RUN_COLUMNS, RUNS.rows, truncated=True)

    view = asyncio.run(views(FakeTools(runs=runs)).health())

    assert view.runs_truncated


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


def test_health_endpoint_returns_the_view():
    app = create_app(NoAgent(), health_views=views(FakeTools()))

    response = get(app, "/v1/views/health")

    assert response.status_code == 200
    payload = response.json()
    assert payload["freshness"] == "current"
    assert payload["runs"][1]["ref"] == "D032"


def test_health_endpoint_reports_mcp_failure_as_503():
    tools = FakeTools(error=ToolCallError("ENGINE_ERROR", "Trino down"))
    app = create_app(NoAgent(), health_views=views(tools))

    response = get(app, "/v1/views/health")

    assert response.status_code == 503
    assert "ENGINE_ERROR" in response.json()["detail"]

"""The agent's tools served from one Gold export, without MCP or Trino."""

import asyncio
from datetime import date, datetime, timezone
from decimal import Decimal

import pytest

from ai_agent.agent_service.contracts import (
    AgentRequest,
    AnswerDecision,
    PlanDecision,
    SqlDraft,
)
from ai_agent.agent_service.loop import AgentLoop
from ai_agent.agent_service.mcp_tools import ToolCallError
from ai_agent.hosted.tools import RunGateway, open_run
from ai_agent.tests.test_agent_loop import FakeProvider

DAILY = "gold.crypto_dbt.daily_snapshot"
FAST = {"request_id": "request-1", "profile": "fast"}


class ListAudit:
    def __init__(self):
        self.entries = []

    def write(self, entry):
        self.entries.append(entry)


@pytest.fixture
def gold_run(export):
    run = open_run(export[0])
    yield run
    run.connection.close()


@pytest.fixture
def call(gold_run):
    """Call several tools within one session, as one question does."""
    gateway = RunGateway(gold_run, ListAudit())

    def calls(*steps):
        async def go():
            async with gateway.session() as tools:
                return [await getattr(tools, name)(*a, **k) for name, a, k in steps]

        return asyncio.run(go())

    return lambda name, *args, **kwargs: calls((name, args, kwargs))[0]


def test_a_run_knows_its_dates_and_sizes(gold_run):
    assert gold_run.run == "20261224T021033Z"
    assert gold_run.latest_date == "2026-12-24"
    assert gold_run.exported_at == datetime(2026, 12, 24, 2, 10, 33, tzinfo=timezone.utc)
    assert set(gold_run.sizes) == set(gold_run.record["tables"])
    assert all(size > 0 for size in gold_run.sizes.values())


def test_schema_comes_from_the_export_record(call, gold_run):
    schema = call("get_table_schema", DAILY)
    assert [(c.name, c.type) for c in schema.columns] == [
        ("snapshot_date", "date"),
        ("coin_id", "varchar"),
        ("price_usd", "double"),
        ("volume_usd_24hr", "double"),
    ]
    assert schema.columns[1].comment == "CoinCap id"
    assert schema.stats.row_count == 183
    assert schema.stats.size_bytes == gold_run.sizes["daily_snapshot"]
    assert schema.stats.last_updated == gold_run.exported_at


def test_catalog_and_docs_come_from_the_exported_dbt_files(call):
    assert len(call("list_tables")) == 5
    assert call("get_model_docs", DAILY).description == "Test copy of daily_snapshot."


def test_snapshot_history_is_empty_not_invented(call):
    assert call("get_table_snapshots", DAILY, limit=2).snapshots == ()


def test_rows_look_like_mcp_rows(call):
    sql = f"""SELECT max(snapshot_date) AS d, CAST(max(price_usd) AS DECIMAL(27, 12)) AS p,
                     count(*) AS n FROM {DAILY}"""
    row = call("execute_query", sql, **FAST).rows[0]
    assert row == (date(2026, 12, 24).isoformat(), str(Decimal("10.000000000000")), 183)


def test_samples_are_served(call):
    sample = call("sample_rows", DAILY, n=2, **FAST)
    assert len(sample.rows) == 2
    assert isinstance(sample.rows[0][0], str)


def test_a_good_query_is_accepted(call):
    explained = call("explain_query", f"SELECT coin_id FROM {DAILY}", **FAST)
    assert explained.valid is True
    assert explained.tables == (DAILY,)


def test_an_unknown_column_is_a_diagnostic(call):
    explained = call("explain_query", f"SELECT nope FROM {DAILY}", **FAST)
    assert explained.valid is False
    assert explained.diagnostic.code == "BinderException"
    assert "nope" in explained.diagnostic.message


@pytest.mark.parametrize("tool", ["explain_query", "execute_query"])
@pytest.mark.parametrize(
    "sql", ["SELECT * FROM read_text('README.md')", "SELECT * FROM silver.x.y"]
)
def test_blocked_sql_raises_a_tool_error(call, tool, sql):
    with pytest.raises(ToolCallError) as blocked:
        call(tool, sql, **FAST)
    assert blocked.value.code == "TABLE_NOT_ALLOWED"


def test_unknown_tables_have_no_schema(call):
    with pytest.raises(ToolCallError) as blocked:
        call("get_table_schema", "silver.x.y")
    assert blocked.value.code == "TABLE_NOT_ALLOWED"


def test_the_query_budget_still_applies(call):
    sql = f"SELECT count(*) AS n FROM {DAILY}"
    for _ in range(3):
        call("execute_query", sql, **FAST)
    with pytest.raises(ToolCallError) as spent:
        call("execute_query", sql, **FAST)
    assert spent.value.code == "BUDGET_EXCEEDED"


def test_the_real_loop_answers_from_duckdb(gold_run):
    audit = ListAudit()
    provider = FakeProvider(
        plan=[
            PlanDecision(
                disposition="answer", reason="ok", tables=(DAILY,), sample_tables=()
            )
        ],
        draft=[
            SqlDraft(
                sql=f"SELECT DISTINCT coin_id FROM {DAILY} ORDER BY coin_id",
                rationale="list coins",
                expected_columns=("coin_id",),
                expects_rows=True,
            )
        ],
        answer=[AnswerDecision(answer="Three coins.", caveats=())],
    )
    question = AgentRequest(question="Which coins?", profile="fast", request_id="q-1")

    result = asyncio.run(AgentLoop(provider, RunGateway(gold_run, audit)).answer(question))

    assert result.refusal_reason is None
    assert result.result_rows == (("bitcoin",), ("ethereum",), ("solana",))
    assert [entry.outcome for entry in audit.entries] == ["success"]


def test_a_huge_cell_never_reaches_the_paid_model(call):
    """The row limit alone lets one cell hold a whole table's text."""
    sql = f"""SELECT array_agg(coin_id || CAST(a.snapshot_date AS varchar)) AS everything
              FROM {DAILY} a CROSS JOIN (VALUES 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12) t(n)"""
    with pytest.raises(ToolCallError, match="too much text"):
        call("execute_query", sql, **FAST)


# The test export covers 2026-10-25 through 2026-12-24. Remove a few days to make a gap.
@pytest.fixture
def gap(gold_run):
    gold_run.connection.execute(
        "DELETE FROM gold.crypto_dbt.daily_snapshot "
        "WHERE snapshot_date BETWEEN DATE '2026-11-05' AND DATE '2026-11-20'"
    )


BITCOIN = f"SELECT price_usd FROM {DAILY} WHERE coin_id = 'bitcoin' AND snapshot_date"
NEAREST = "The nearest days with data are November 4, 2026 and November 21, 2026."


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        (f"{BITCOIN} = DATE '2026-11-10'", f"There's no data for November 10, 2026. {NEAREST}"),
        (
            f"{BITCOIN} BETWEEN DATE '2026-11-08' AND DATE '2026-11-12'",
            f"There's no data from November 8, 2026 to November 12, 2026. {NEAREST}",
        ),
        (
            f"SELECT avg(price_usd) AS p FROM {DAILY} WHERE snapshot_date = DATE '2026-11-10'",
            f"There's no data for November 10, 2026. {NEAREST}",
        ),
        (
            f"{BITCOIN} = DATE '2027-01-05'",
            "There's no data for January 5, 2027. "
            "The nearest day with data is December 24, 2026.",
        ),
    ],
)
def test_a_date_without_data_is_named_with_the_nearest_days(call, gap, sql, message):
    with pytest.raises(ToolCallError) as failure:
        call("execute_query", sql, **FAST)
    assert failure.value.code == "NO_DATA"
    assert failure.value.message == message


def test_an_empty_result_on_a_covered_date_is_left_to_the_agent(call, gap):
    sql = f"SELECT price_usd FROM {DAILY} WHERE coin_id = 'x' AND snapshot_date = DATE '2026-12-01'"
    assert call("execute_query", sql, **FAST).rows == ()

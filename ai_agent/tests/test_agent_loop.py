"""Tests for bounded state transitions, retries, checks, and terminal envelopes."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import pytest

from ai_agent.agent_service import loop as loop_module
from ai_agent.agent_service.contracts import (
    AgentRequest,
    AgentResponse,
    AnswerDecision,
    CriticDecision,
    PlanDecision,
    ResultView,
    ServiceFailure,
    SqlDraft,
)
from ai_agent.agent_service.loop import AgentLoop
from ai_agent.agent_service.mcp_tools import ToolCallError
from ai_agent.agent_service.provider import LlmGeneration, LlmUsage, ProviderError
from ai_agent.mcp_server.metadata_models import (
    ColumnDocs,
    ColumnSchema,
    ModelDocs,
    TableSchema,
    TableSnapshot,
    TableSnapshots,
    TableStats,
    TableSummary,
)
from ai_agent.mcp_server.query_executor import (
    DATA_CAVEATS,
    ExecutedQuery,
    QueryExecutionStats,
)
from ai_agent.mcp_server.query_explainer import QueryDiagnostic, QueryExplanation
from ai_agent.mcp_server.query_sampler import SampleRows

TABLE = "gold.crypto_dbt.daily_snapshot"
NOW = datetime(2026, 8, 7, tzinfo=timezone.utc)


def plan(*, disposition="answer", tables=(TABLE,), samples=()):
    return PlanDecision(
        disposition=disposition,
        reason="supported" if disposition == "answer" else "not in Gold",
        tables=tables,
        sample_tables=samples,
    )


def draft(sql="SELECT symbol FROM gold.crypto_dbt.daily_snapshot"):
    return SqlDraft(
        sql=sql,
        rationale="select the requested symbol",
        expected_columns=("symbol",),
        expects_rows=True,
    )


def executed(*, rows=(("BTC",),), truncated=False):
    return ExecutedQuery(
        columns=("symbol",),
        rows=rows,
        truncated=truncated,
        tables=(TABLE,),
        stats=QueryExecutionStats(
            rows_read=20,
            bytes_read=4096,
            elapsed_ms=15,
        ),
        query_id="query-1",
        caveats=DATA_CAVEATS,
    )


class FakeProvider:
    def __init__(self, **stages):
        self.stages = {name: list(values) for name, values in stages.items()}
        self.calls = []

    def model_id(self, profile):
        return "claude-sonnet-5-5" if profile == "fast" else "claude-opus-5"

    async def generate(self, **kwargs):
        self.calls.append(kwargs)
        value = self.stages[kwargs["stage"]].pop(0)
        if isinstance(value, Exception):
            raise value
        assert isinstance(value, kwargs["output_type"])
        return LlmGeneration(
            output=value,
            response_id=f"fake-{kwargs['stage']}",
            stop_reason="end_turn",
            usage=LlmUsage(input_tokens=10, output_tokens=5),
        )


class SlowProvider(FakeProvider):
    async def generate(self, **kwargs):
        await asyncio.sleep(0.02)
        return await super().generate(**kwargs)


class FakeTools:
    def __init__(self, *, explanations=None, executions=None, sample=None):
        self.calls = []
        self.explanations = list(
            explanations
            or [
                QueryExplanation(sql="SELECT 1", tables=(TABLE,), valid=True)
                for _ in range(4)
            ]
        )
        self.executions = list(executions or [executed()])
        self.sample = sample or SampleRows(
            table=TABLE,
            columns=("symbol",),
            rows=(("BTC",),),
        )

    async def list_tables(self):
        self.calls.append(("list_tables", None))
        return (
            TableSummary(
                table=TABLE,
                description="Daily ranked crypto market snapshot.",
            ),
        )

    async def get_model_docs(self, model):
        self.calls.append(("get_model_docs", model))
        return ModelDocs(
            model="daily_snapshot",
            table=TABLE,
            description="Daily ranked crypto market snapshot.",
            columns=(ColumnDocs(name="symbol", description="Ticker"),),
            tests=(),
        )

    async def get_table_schema(self, table):
        self.calls.append(("get_table_schema", table))
        return TableSchema(
            table=TABLE,
            columns=(ColumnSchema(name="symbol", type="varchar"),),
            stats=TableStats(row_count=20, size_bytes=4096, last_updated=NOW),
        )

    async def get_table_snapshots(self, table, *, limit=2):
        self.calls.append(("get_table_snapshots", (table, limit)))
        return TableSnapshots(
            table=TABLE,
            snapshots=(
                TableSnapshot(
                    snapshot_id=1,
                    committed_at=NOW,
                    operation="append",
                ),
            ),
        )

    async def sample_rows(self, table, **kwargs):
        self.calls.append(("sample_rows", (table, kwargs)))
        if isinstance(self.sample, Exception):
            raise self.sample
        return self.sample

    async def explain_query(self, sql, **kwargs):
        self.calls.append(("explain_query", (sql, kwargs)))
        value = self.explanations.pop(0)
        if isinstance(value, Exception):
            raise value
        return value.model_copy(update={"sql": sql})

    async def execute_query(self, sql, **kwargs):
        self.calls.append(("execute_query", (sql, kwargs)))
        value = self.executions.pop(0)
        if isinstance(value, Exception):
            raise value
        return value


class FakeGateway:
    def __init__(self, tools):
        self.tools = tools
        self.opened = 0

    @asynccontextmanager
    async def session(self):
        self.opened += 1
        yield self.tools


class SlowLifecycleGateway(FakeGateway):
    def __init__(self, tools, *, setup_delay=0, teardown_delay=0):
        super().__init__(tools)
        self.setup_delay = setup_delay
        self.teardown_delay = teardown_delay

    @asynccontextmanager
    async def session(self):
        self.opened += 1
        await asyncio.sleep(self.setup_delay)
        try:
            yield self.tools
        finally:
            await asyncio.sleep(self.teardown_delay)


def run(loop, *, profile="fast", request_id="request-1"):
    return asyncio.run(
        loop.answer(
            AgentRequest(
                question="Which symbols are available?",
                profile=profile,
                request_id=request_id,
            )
        )
    )


def test_fast_profile_reaches_answer_without_a_critic():
    provider = FakeProvider(
        plan=[plan()],
        draft=[draft()],
        answer=[AnswerDecision(answer="BTC is available.", caveats=())],
    )
    tools = FakeTools()

    result = run(AgentLoop(provider, FakeGateway(tools)))

    assert result.answer == "BTC is available."
    assert result.refusal_reason is None
    assert result.sql == draft().sql
    assert result.tables_used == (TABLE,)
    assert result.result_stats.bytes_read == 4096
    assert result.result_columns == ("symbol",)
    assert result.result_rows == (("BTC",),)
    assert result.result_truncated is False
    assert result.model_id == "claude-sonnet-5-5"
    assert "critic_passed" not in result.confidence
    assert [call["stage"] for call in provider.calls] == ["plan", "draft", "answer"]
    assert [name for name, _ in tools.calls].count("explain_query") == 1
    assert [name for name, _ in tools.calls].count("execute_query") == 1


def test_thorough_critic_gets_one_refinement_then_passes():
    provider = FakeProvider(
        plan=[plan()],
        draft=[
            draft("SELECT symbol FROM gold.crypto_dbt.daily_snapshot LIMIT 1"),
            draft(),
        ],
        critic=[
            CriticDecision(verdict="fail", reason="LIMIT 1 is incomplete"),
            CriticDecision(verdict="pass", reason="matches the question"),
        ],
        answer=[AnswerDecision(answer="BTC is available.", caveats=())],
    )
    tools = FakeTools(executions=[executed(truncated=True), executed()])

    result = run(AgentLoop(provider, FakeGateway(tools)), profile="thorough")

    assert result.answer == "BTC is available."
    assert result.model_id == "claude-opus-5"
    assert "critic_passed" in result.confidence
    assert [call["stage"] for call in provider.calls] == [
        "plan",
        "draft",
        "critic",
        "draft",
        "critic",
        "answer",
    ]
    assert "CRITIC failed" in provider.calls[3]["prompt"]


def test_thorough_refuses_when_the_single_critic_refinement_also_fails():
    provider = FakeProvider(
        plan=[plan()],
        draft=[draft(), draft()],
        critic=[
            CriticDecision(verdict="fail", reason="first semantic mismatch"),
            CriticDecision(verdict="fail", reason="refinement still mismatched"),
        ],
    )
    tools = FakeTools(executions=[executed(), executed()])

    result = run(AgentLoop(provider, FakeGateway(tools)), profile="thorough")

    assert result.answer is None
    assert "refinement still mismatched" in result.refusal_reason
    assert [call["stage"] for call in provider.calls].count("critic") == 2
    assert [name for name, _ in tools.calls].count("execute_query") == 2


def test_refinement_failure_does_not_mix_sql_with_prior_execution_evidence():
    invalid = QueryExplanation(
        sql="bad",
        tables=(TABLE,),
        valid=False,
        diagnostic=QueryDiagnostic(code="COLUMN_NOT_FOUND", message="missing"),
    )
    second_sql = "SELECT missing FROM gold.crypto_dbt.daily_snapshot"
    provider = FakeProvider(
        plan=[plan()],
        draft=[draft(), draft(second_sql)],
        critic=[CriticDecision(verdict="fail", reason="refine once")],
    )
    tools = FakeTools(
        explanations=[
            QueryExplanation(sql="first", tables=(TABLE,), valid=True),
            invalid,
        ],
        executions=[executed()],
    )

    result = run(AgentLoop(provider, FakeGateway(tools)), profile="thorough")

    assert result.answer is None
    assert result.sql == second_sql
    assert result.tables_used == ()
    assert result.result_stats is None
    assert result.result_columns == ()
    assert result.result_rows == ()
    assert "sql_planned_by_trino" not in result.confidence


def test_plan_can_refuse_without_drafting_or_touching_business_rows():
    provider = FakeProvider(plan=[plan(disposition="refuse", tables=())])
    tools = FakeTools()

    result = run(AgentLoop(provider, FakeGateway(tools)))

    assert result.answer is None
    assert result.refusal_reason == "not in Gold"
    assert result.sql is None
    # PLAN reads metadata only (catalog + live schema); nothing that charges a budget.
    assert {name for name, _ in tools.calls} == {"list_tables", "get_table_schema"}


def test_plan_sees_live_columns_and_explore_reuses_the_schema():
    """I24: PLAN refused market-cap questions because the table description did not
    mention market cap. It must see the live column names, not only the prose."""
    provider = FakeProvider(
        plan=[plan()],
        draft=[draft()],
        answer=[AnswerDecision(answer="ok", caveats=())],
    )
    tools = FakeTools()

    run(AgentLoop(provider, FakeGateway(tools)))

    plan_prompt = provider.calls[0]["prompt"]
    assert '"live_columns"' in plan_prompt
    # One schema read per catalog table, at PLAN; EXPLORE does not fetch it again.
    schema_reads = [value for name, value in tools.calls if name == "get_table_schema"]
    assert len(schema_reads) == len(set(schema_reads))


BROKEN = "gold.crypto_dbt.weekly_roll_avg"


class OneBrokenSchemaTools(FakeTools):
    """A two-table catalog where one table's metadata cannot be read."""

    async def list_tables(self):
        healthy = await super().list_tables()
        return healthy + (TableSummary(table=BROKEN, description="Rolling averages."),)

    async def get_table_schema(self, table):
        if table == BROKEN:
            self.calls.append(("get_table_schema", table))
            raise ToolCallError("ENGINE_ERROR", "metadata unavailable", retryable=True)
        return await super().get_table_schema(table)


def test_one_unavailable_schema_does_not_block_questions_about_other_tables():
    provider = FakeProvider(
        plan=[plan()],
        draft=[draft()],
        answer=[AnswerDecision(answer="BTC is available.", caveats=())],
    )
    tools = OneBrokenSchemaTools()

    result = run(AgentLoop(provider, FakeGateway(tools)))

    assert result.answer == "BTC is available."
    plan_prompt = provider.calls[0]["prompt"]
    assert '"live_columns": null' in plan_prompt
    assert "temporarily unavailable" in plan_prompt


def test_unavailable_schema_of_a_selected_table_refuses_after_one_retry():
    provider = FakeProvider(plan=[plan(tables=(BROKEN,))])
    tools = OneBrokenSchemaTools()

    result = run(AgentLoop(provider, FakeGateway(tools)))

    assert result.answer is None
    assert "metadata unavailable" in result.refusal_reason
    assert [value for name, value in tools.calls if name == "get_table_schema"].count(BROKEN) == 2


def test_unknown_or_excessive_plan_is_refused_deterministically():
    unknown = FakeProvider(plan=[plan(tables=("gold.crypto_dbt.unknown",))])
    unknown_result = run(AgentLoop(unknown, FakeGateway(FakeTools())))
    assert "unknown or duplicate" in unknown_result.refusal_reason

    sampled = FakeProvider(plan=[plan(samples=(TABLE, TABLE))])
    sampled_result = run(AgentLoop(sampled, FakeGateway(FakeTools())))
    assert "invalid or excessive" in sampled_result.refusal_reason


def test_semantic_validation_failure_is_fed_to_one_fast_retry():
    invalid = QueryExplanation(
        sql="bad",
        tables=(TABLE,),
        valid=False,
        diagnostic=QueryDiagnostic(code="COLUMN_NOT_FOUND", message="missing"),
    )
    provider = FakeProvider(
        plan=[plan()],
        draft=[draft("SELECT missing FROM gold.crypto_dbt.daily_snapshot"), draft()],
        answer=[AnswerDecision(answer="BTC is available.", caveats=())],
    )
    tools = FakeTools(
        explanations=[
            invalid,
            QueryExplanation(sql="good", tables=(TABLE,), valid=True),
        ]
    )

    result = run(AgentLoop(provider, FakeGateway(tools)))

    assert result.answer == "BTC is available."
    assert "COLUMN_NOT_FOUND" in provider.calls[2]["prompt"]
    assert [name for name, _ in tools.calls].count("explain_query") == 2
    assert [name for name, _ in tools.calls].count("execute_query") == 1


def test_budget_exhaustion_forces_a_visible_refusal():
    provider = FakeProvider(plan=[plan()], draft=[draft()])
    tools = FakeTools(
        explanations=[
            ToolCallError(
                "BUDGET_EXCEEDED",
                "No engine tokens remain.",
                hint="Stop this request.",
            )
        ]
    )

    result = run(AgentLoop(provider, FakeGateway(tools)))

    assert result.answer is None
    assert "BUDGET_EXCEEDED" in result.refusal_reason
    assert result.sql == draft().sql
    assert [call["stage"] for call in provider.calls] == ["plan", "draft"]


def test_empty_required_results_exhaust_the_fast_retry_bound():
    provider = FakeProvider(
        plan=[plan()],
        draft=[draft(), draft()],
    )
    tools = FakeTools(executions=[executed(rows=()), executed(rows=())])

    result = run(AgentLoop(provider, FakeGateway(tools)))

    assert result.answer is None
    assert "returned no rows" in result.refusal_reason
    assert [name for name, _ in tools.calls].count("execute_query") == 2
    assert result.result_stats.bytes_read == 4096
    # The refusal still carries the (empty) evidence that failed the check.
    assert result.result_columns == ("symbol",)
    assert result.result_rows == ()


def test_sampling_is_used_only_when_plan_requests_it():
    provider = FakeProvider(
        plan=[plan(samples=(TABLE,))],
        draft=[draft()],
        answer=[AnswerDecision(answer="BTC is available.", caveats=())],
    )
    tools = FakeTools()

    result = run(AgentLoop(provider, FakeGateway(tools)))

    assert result.answer is not None
    assert [name for name, _ in tools.calls].count("sample_rows") == 1
    assert '"sample"' in provider.calls[1]["prompt"]


def test_truncation_is_always_propagated_as_a_terminal_caveat():
    provider = FakeProvider(
        plan=[plan()],
        draft=[draft()],
        answer=[AnswerDecision(answer="A bounded list was returned.", caveats=())],
    )

    result = run(
        AgentLoop(
            provider,
            FakeGateway(FakeTools(executions=[executed(truncated=True)])),
        )
    )

    assert result.answer is not None
    assert any("truncated" in caveat for caveat in result.caveats)
    assert result.result_truncated is True


def test_a_fitting_view_is_kept_and_a_misfitting_one_dropped():
    two_rows = (("BTC",), ("ETH",))
    good = ResultView(kind="table", columns=("symbol",), x=None, y=None)
    bad = ResultView(kind="line", columns=(), x="symbol", y="symbol")
    for proposed, expected in ((good, good), (bad, None)):
        provider = FakeProvider(
            plan=[plan()],
            draft=[draft()],
            answer=[AnswerDecision(answer="BTC and ETH.", caveats=(), view=proposed)],
        )
        tools = FakeTools(executions=[executed(rows=two_rows)])

        result = run(AgentLoop(provider, FakeGateway(tools)))

        # A view that does not fit costs the chart, never the answer.
        assert result.answer == "BTC and ETH."
        assert result.result_view == expected


def test_check_rejects_extra_columns_and_tableless_queries():
    extra_columns = executed().model_copy(
        update={"columns": ("symbol", "extra"), "rows": (("BTC", 1),)}
    )
    error, _ = AgentLoop._check_result(
        draft(), extra_columns, planned_tables=(TABLE,)
    )
    assert "exactly match" in error

    tableless = executed().model_copy(update={"tables": ()})
    error, _ = AgentLoop._check_result(draft(), tableless, planned_tables=(TABLE,))
    assert "outside the approved plan" in error


def test_provider_failure_becomes_a_terminal_refusal():
    provider = FakeProvider(plan=[ProviderError("provider unavailable")])

    result = run(AgentLoop(provider, FakeGateway(FakeTools())))

    assert result.answer is None
    assert result.refusal_reason == "provider unavailable"
    assert result.sql is None


def test_blank_answer_is_refused_after_preserving_execution_evidence():
    provider = FakeProvider(
        plan=[plan()],
        draft=[draft()],
        answer=[AnswerDecision(answer="   ", caveats=())],
    )

    result = run(AgentLoop(provider, FakeGateway(FakeTools())))

    assert result.answer is None
    assert "empty text" in result.refusal_reason
    assert result.sql == draft().sql
    assert result.result_stats.bytes_read == 4096


def test_profile_wall_clock_deadline_forces_refusal(monkeypatch):
    monkeypatch.setitem(loop_module._PROFILE_TIMEOUTS, "fast", 0.001)
    provider = SlowProvider(plan=[plan()])

    result = run(AgentLoop(provider, FakeGateway(FakeTools())))

    assert result.answer is None
    assert "wall-clock limit" in result.refusal_reason
    assert result.sql is None


def test_profile_deadline_covers_mcp_session_setup(monkeypatch):
    monkeypatch.setitem(loop_module._PROFILE_TIMEOUTS, "fast", 0.001)

    result = run(
        AgentLoop(
            FakeProvider(plan=[plan()]),
            SlowLifecycleGateway(FakeTools(), setup_delay=0.02),
        )
    )

    assert result.answer is None
    assert "wall-clock limit" in result.refusal_reason


def test_profile_deadline_covers_mcp_session_teardown(monkeypatch):
    monkeypatch.setitem(loop_module._PROFILE_TIMEOUTS, "fast", 0.001)

    result = run(
        AgentLoop(
            FakeProvider(plan=[plan(disposition="refuse", tables=())]),
            SlowLifecycleGateway(FakeTools(), teardown_delay=0.02),
        )
    )

    assert result.answer is None
    assert "wall-clock limit" in result.refusal_reason


def test_missing_request_id_is_generated_once_and_reused_by_tools():
    provider = FakeProvider(
        plan=[plan()],
        draft=[draft()],
        answer=[AnswerDecision(answer="BTC is available.", caveats=())],
    )
    tools = FakeTools()

    result = run(
        AgentLoop(provider, FakeGateway(tools)),
        request_id=None,
    )

    assert result.request_id.startswith("agent-")
    explained = next(value for name, value in tools.calls if name == "explain_query")
    executed_call = next(
        value for name, value in tools.calls if name == "execute_query"
    )
    assert explained[1]["request_id"] == result.request_id
    assert executed_call[1]["request_id"] == result.request_id


class TaskGroupGateway:
    """Mimics the MCP HTTP client: the session body runs inside a task group."""

    def __init__(self, tools):
        self.tools = tools

    @asynccontextmanager
    async def session(self):
        async with asyncio.TaskGroup() as group:
            group.create_task(asyncio.sleep(0))
            yield self.tools


def test_provider_error_inside_task_group_session_keeps_its_reason():
    provider = FakeProvider(plan=[ProviderError("Claude plan request failed: 401 invalid x-api-key")])
    response = asyncio.run(
        AgentLoop(provider, TaskGroupGateway(FakeTools())).answer(
            AgentRequest(question="What was Bitcoin's price?", profile="fast")
        )
    )
    assert response.refusal_reason == "Claude plan request failed: 401 invalid x-api-key"


# --- service failures: an outage is labelled, not passed off as a refusal ---------------


def test_model_outage_carries_a_readable_service_failure():
    outage = ServiceFailure(service="model", message="The key was rejected.", retryable=False)
    provider = FakeProvider(
        plan=[ProviderError("Claude plan request failed: 401 {'type': 'error'}", outage=outage)]
    )

    result = run(AgentLoop(provider, FakeGateway(FakeTools())))

    # The raw text stays in refusal_reason: the eval grader matches on it (I23, I26).
    assert result.refusal_reason == "Claude plan request failed: 401 {'type': 'error'}"
    assert result.service_failure == outage


def test_unusable_model_output_is_still_a_plain_refusal():
    provider = FakeProvider(plan=[ProviderError("Claude plan stopped with reason 'refusal'.")])

    result = run(AgentLoop(provider, FakeGateway(FakeTools())))

    assert result.service_failure is None


class UnreachableTools(FakeTools):
    async def list_tables(self):
        raise ToolCallError(
            "ENGINE_ERROR", "MCP tool list_tables could not be reached: boom",
            retryable=True, unreachable=True,
        )


def test_unreachable_mcp_tool_is_a_data_service_failure():
    result = run(AgentLoop(FakeProvider(plan=[plan()]), FakeGateway(UnreachableTools())))

    assert result.refusal_reason.startswith("MCP failed with ENGINE_ERROR")
    assert result.service_failure.service == "data"
    assert result.service_failure.retryable is True


class ConnectError(Exception):
    """Stands in for httpx.ConnectError, raised when the MCP server is not listening."""


class OneErrorGroup(Exception):
    """Stands in for the ExceptionGroup a task group raises; _sole_leaf duck-types it."""

    def __init__(self, error):
        super().__init__("unhandled errors in a TaskGroup (1 sub-exception)")
        self.exceptions = (error,)


class RefusingGateway(FakeGateway):
    def __init__(self, error):
        super().__init__(FakeTools())
        self.error = error

    @asynccontextmanager
    async def session(self):
        raise self.error
        yield  # pragma: no cover - makes this an async generator


@pytest.mark.parametrize(
    ("error", "service"),
    [
        (ConnectError("All connection attempts failed"), "data"),
        (OneErrorGroup(ConnectionRefusedError("refused")), "data"),
        (KeyError("unexpected"), "agent"),
    ],
)
def test_unexpected_errors_are_classified(error, service):
    result = run(AgentLoop(FakeProvider(plan=[plan()]), RefusingGateway(error)))

    assert result.refusal_reason.startswith("Agent infrastructure failed")
    assert result.service_failure.service == service


def test_an_answer_cannot_carry_a_service_failure():
    with pytest.raises(ValueError, match="cannot carry a service failure"):
        AgentResponse(
            answer="BTC is available.",
            service_failure=ServiceFailure(service="model", message="down", retryable=True),
            profile="fast",
            request_id="request-1",
            model_id="fast-model",
        )


def test_a_plan_refusal_is_marked_declined():
    provider = FakeProvider(plan=[plan(disposition="refuse", tables=())])

    result = run(AgentLoop(provider, FakeGateway(FakeTools())))

    assert result.declined is True
    assert result.refusal_reason == "not in Gold"


def test_a_missed_deadline_is_not_marked_declined(monkeypatch):
    monkeypatch.setitem(loop_module._PROFILE_TIMEOUTS, "fast", 0.001)

    result = run(AgentLoop(SlowProvider(plan=[plan()]), FakeGateway(FakeTools())))

    assert result.answer is None
    assert result.declined is False


@pytest.mark.parametrize(
    ("stages", "tools"),
    [
        ({"plan": [ProviderError("x")]}, {}),
        (
            {"plan": [plan()], "draft": [draft()]},
            {"explanations": [ToolCallError("ENGINE_ERROR", "x")]},
        ),
        ({"plan": [plan(tables=("gold.crypto_dbt.nope",))]}, {}),
    ],
    ids=["provider", "tool", "unusable plan"],
)
def test_failures_are_not_marked_declined(stages, tools):
    result = run(AgentLoop(FakeProvider(**stages), FakeGateway(FakeTools(**tools))))

    assert result.answer is None
    assert result.declined is False


def test_an_answer_cannot_be_declined():
    with pytest.raises(ValueError, match="cannot be marked declined"):
        AgentResponse(
            answer="BTC",
            declined=True,
            profile="fast",
            request_id="request-1",
            model_id="fast-model",
        )

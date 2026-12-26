"""Bounded state machine for one-shot natural-language lakehouse questions."""

import asyncio
import re
import sys
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from time import monotonic
from typing import Any
from uuid import uuid4

from ai_agent.agent_service.claims import supported_answer, supported_caveat
from ai_agent.agent_service.contracts import (
    PROMPT_VERSION,
    AgentRequest,
    AgentResponse,
    AnswerDecision,
    CatalogContext,
    CriticDecision,
    ExplorationContext,
    PlanDecision,
    ResultView,
    ServiceFailure,
    SqlDraft,
)
from ai_agent.agent_service.grounding import TRUNCATION_NOTICE, evidence_for
from ai_agent.agent_service.mcp_tools import (
    AgentTools,
    ToolCallError,
    ToolGateway,
    TracingAgentTools,
)
from ai_agent.agent_service.prompts import SYSTEM_PROMPT, prompt
from ai_agent.agent_service.provider import ProviderError, StructuredLlm
from ai_agent.agent_service.tracing import (
    AgentTrace,
    NullTraceSink,
    TraceSink,
    elapsed_ms,
)
from ai_agent.mcp_server.budget import BudgetProfile
from ai_agent.mcp_server.metadata_models import TableSchema
from ai_agent.mcp_server.query_executor import ExecutedQuery

_PROFILE_TIMEOUTS: dict[BudgetProfile, float] = {"fast": 30.0, "thorough": 120.0}
_PROFILE_ATTEMPTS: dict[BudgetProfile, int] = {"fast": 2, "thorough": 4}
_PROFILE_SAMPLE_CAPS: dict[BudgetProfile, int] = {"fast": 1, "thorough": 2}
MAX_PLAN_TABLES = 3
MAX_EXPECTED_COLUMNS = 20


class LoopDeadlineExceeded(Exception):
    """The profile wall-clock deadline expired between deterministic states."""


class AgentLoop:
    """Own loop transitions while the MCP layer continues to own enforcement."""

    def __init__(
        self,
        provider: StructuredLlm,
        gateway: ToolGateway,
        *,
        trace_sink: TraceSink | None = None,
        timer: Callable[[], float] = monotonic,
    ) -> None:
        self._provider = provider
        self._gateway = gateway
        self._trace_sink = trace_sink or NullTraceSink()
        self._timer = timer

    async def answer(self, request: AgentRequest) -> AgentResponse:
        """Run one cold question to ANSWER or REFUSE within its profile deadline."""
        request_id = request.request_id or f"agent-{uuid4()}"
        deadline = self._timer() + _PROFILE_TIMEOUTS[request.profile]
        trace = AgentTrace(
            self._trace_sink,
            request_id=request_id,
            profile=request.profile,
            model_id=self._provider.model_id(request.profile),
            prompt_version=PROMPT_VERSION,
            timer=self._timer,
        )
        trace.event(
            "request.started",
            status="started",
            stage="request",
            metadata={"question_chars": len(request.question)},
            content={"request": request},
        )
        response = await self._run(request, request_id, deadline, trace)
        trace.event(
            "request.completed",
            status="succeeded" if response.answer is not None else "failed",
            stage="request",
            metadata={
                "outcome": "answer" if response.answer is not None else "refusal",
                "confidence_checks": len(response.confidence),
                "tables_used": len(response.tables_used),
            },
            content={"response": response},
        )
        return response

    async def _run(
        self,
        request: AgentRequest,
        request_id: str,
        deadline: float,
        trace: AgentTrace,
    ) -> AgentResponse:
        confidence: list[str] = []
        caveats: list[str] = []
        last_sql: str | None = None
        tables_used: tuple[str, ...] = ()
        result: ExecutedQuery | None = None

        try:
            async with self._session_within(deadline, trace) as raw_tools:
                tools = TracingAgentTools(raw_tools, trace)
                catalog = await self._within(deadline, tools.list_tables())
                # PLAN must judge whether a column exists from the live schema, never
                # from description prose: a summary that names "price and rank" made it
                # refuse market-cap questions on a table that has market_cap_usd (I24).
                # Schema reads are metadata calls and do not charge the query budget.
                schemas = await self._catalog_schemas(tools, catalog, deadline)
                plan = await self._llm(
                    deadline,
                    trace=trace,
                    profile=request.profile,
                    stage="plan",
                    attempt=None,
                    payload={
                        "question": request.question,
                        "catalog": CatalogContext(
                            tables=tuple(
                                {
                                    **table.model_dump(mode="json"),
                                    **_live_columns(schemas[table.table.casefold()]),
                                }
                                for table in catalog
                            )
                        ).model_dump(mode="json"),
                    },
                    output_type=PlanDecision,
                )
                trace.event(
                    "state.completed",
                    status="succeeded",
                    stage="plan",
                    metadata={"disposition": plan.disposition},
                    content={"decision": plan},
                )
                allowed = {table.table.casefold(): table.table for table in catalog}
                plan_error = self._plan_error(plan, allowed, request.profile)
                if plan_error:
                    return self._refusal(
                        request,
                        request_id,
                        plan_error,
                        confidence=confidence,
                    )
                if plan.disposition == "refuse":
                    return self._refusal(
                        request,
                        request_id,
                        plan.reason,
                        confidence=confidence,
                        declined=True,
                    )
                confidence.extend(
                    ("question_classified_answerable", "tables_allowed_by_catalog")
                )

                selected = tuple(allowed[table.casefold()] for table in plan.tables)
                exploration = await self._explore(
                    tools,
                    selected,
                    sample_tables={table.casefold() for table in plan.sample_tables},
                    schemas=schemas,
                    request_id=request_id,
                    profile=request.profile,
                    deadline=deadline,
                )
                trace.event(
                    "state.completed",
                    status="succeeded",
                    stage="explore",
                    metadata={"table_count": len(selected)},
                    content={"exploration": exploration},
                )
                confidence.append("live_schema_loaded")
                base_confidence = tuple(confidence)

                feedback: str | None = None
                critic_refinement_used = False
                attempts = _PROFILE_ATTEMPTS[request.profile]
                for attempt in range(1, attempts + 1):
                    is_critic_refinement = critic_refinement_used
                    confidence = list(base_confidence)
                    caveats = []
                    tables_used = ()
                    result = None
                    draft = await self._llm(
                        deadline,
                        trace=trace,
                        profile=request.profile,
                        stage="draft",
                        attempt=attempt,
                        payload={
                            "question": request.question,
                            "selected_tables": selected,
                            "exploration": exploration.model_dump(mode="json"),
                            "prior_failure": feedback,
                            "attempt": attempt,
                            "maximum_attempts": attempts,
                        },
                        output_type=SqlDraft,
                    )
                    last_sql = draft.sql.strip()
                    draft_error = self._draft_error(draft)
                    if draft_error:
                        feedback = draft_error
                        trace.event(
                            "retry.feedback",
                            status="failed",
                            stage="draft",
                            attempt=attempt,
                            metadata={"will_retry": not is_critic_refinement},
                            content={"feedback": feedback, "draft": draft},
                        )
                        if is_critic_refinement:
                            break
                        continue

                    try:
                        explained = await self._within(
                            deadline,
                            tools.explain_query(
                                last_sql,
                                request_id=request_id,
                                profile=request.profile,
                            ),
                        )
                    except ToolCallError as exc:
                        if is_critic_refinement or not self._can_redraft(
                            exc, attempt, attempts
                        ):
                            return self._tool_refusal(
                                request,
                                request_id,
                                exc,
                                sql=last_sql,
                                confidence=confidence,
                            )
                        feedback = self._tool_feedback("VALIDATE", exc)
                        trace.event(
                            "retry.feedback",
                            status="failed",
                            stage="validate",
                            attempt=attempt,
                            metadata={"will_retry": True, "error_code": exc.code},
                            content={"feedback": feedback, "error": exc},
                        )
                        continue
                    if not explained.valid:
                        diagnostic = explained.diagnostic
                        feedback = "VALIDATE failed: " + (
                            f"{diagnostic.code}: {diagnostic.message}"
                            if diagnostic
                            else "Trino rejected the query semantics."
                        )
                        trace.event(
                            "retry.feedback",
                            status="failed",
                            stage="validate",
                            attempt=attempt,
                            metadata={
                                "will_retry": not is_critic_refinement
                                and attempt < attempts
                            },
                            content={"feedback": feedback, "explanation": explained},
                        )
                        if is_critic_refinement or attempt == attempts:
                            break
                        continue
                    confidence.append("sql_planned_by_trino")

                    try:
                        result = await self._within(
                            deadline,
                            tools.execute_query(
                                last_sql,
                                request_id=request_id,
                                profile=request.profile,
                            ),
                        )
                    except ToolCallError as exc:
                        if is_critic_refinement or not self._can_redraft(
                            exc, attempt, attempts
                        ):
                            return self._tool_refusal(
                                request,
                                request_id,
                                exc,
                                sql=last_sql,
                                confidence=confidence,
                            )
                        feedback = self._tool_feedback("EXECUTE", exc)
                        trace.event(
                            "retry.feedback",
                            status="failed",
                            stage="execute",
                            attempt=attempt,
                            metadata={"will_retry": True, "error_code": exc.code},
                            content={"feedback": feedback, "error": exc},
                        )
                        continue

                    tables_used = result.tables
                    check_error, passed = self._check_result(
                        draft,
                        result,
                        planned_tables=selected,
                    )
                    confidence.extend(
                        check for check in passed if check not in confidence
                    )
                    trace.event(
                        "check.completed",
                        status="failed" if check_error else "succeeded",
                        stage="check",
                        attempt=attempt,
                        metadata={
                            "passed_checks": len(passed),
                            "will_retry": bool(
                                check_error
                                and not is_critic_refinement
                                and attempt < attempts
                            ),
                        },
                        content={
                            "draft": draft,
                            "result": result,
                            "passed": passed,
                            "error": check_error,
                        },
                    )
                    if check_error:
                        feedback = check_error
                        if is_critic_refinement or attempt == attempts:
                            break
                        continue
                    caveats = list(result.caveats)
                    if result.truncated:
                        caveats.insert(0, TRUNCATION_NOTICE)

                    if request.profile == "thorough":
                        critic = await self._llm(
                            deadline,
                            trace=trace,
                            profile=request.profile,
                            stage="critic",
                            attempt=attempt,
                            payload=self._result_payload(
                                request.question,
                                last_sql,
                                exploration,
                                result,
                            ),
                            output_type=CriticDecision,
                        )
                        if critic.verdict == "fail":
                            feedback = f"CRITIC failed: {critic.reason}"
                            trace.event(
                                "retry.feedback",
                                status="failed",
                                stage="critic",
                                attempt=attempt,
                                metadata={
                                    "will_retry": not is_critic_refinement
                                    and attempt < attempts
                                },
                                content={"feedback": feedback, "critic": critic},
                            )
                            if is_critic_refinement or attempt == attempts:
                                break
                            critic_refinement_used = True
                            continue
                        confidence.append("critic_passed")

                    evidence = evidence_for(result.columns, result.rows, result.truncated)
                    summary = evidence.summary
                    answer_payload = self._result_payload(
                        request.question, last_sql, exploration, result
                    )
                    answer_payload["verified_summary"] = summary
                    answered = await self._llm(
                        deadline,
                        trace=trace,
                        profile=request.profile,
                        stage="answer",
                        attempt=attempt,
                        payload=answer_payload,
                        output_type=AnswerDecision,
                    )
                    if not answered.answer.strip():
                        return self._refusal(
                            request,
                            request_id,
                            "ANSWER returned empty text and was rejected.",
                            sql=last_sql,
                            tables_used=tables_used,
                            result=result,
                            caveats=caveats,
                            confidence=confidence,
                        )
                    replace = not supported_answer(answered.answer, evidence, last_sql)
                    removed = 0
                    for caveat in answered.caveats:
                        if caveat in caveats:
                            continue
                        if not supported_caveat(caveat, evidence, last_sql):
                            removed += 1
                        else:
                            caveats.append(caveat)
                    if replace or removed:
                        trace.event(
                            "answer_grounding_fallback",
                            status="info",
                            stage="answer",
                            attempt=attempt,
                            metadata={"answer_replaced": replace, "caveats_removed": removed},
                        )
                    view = answered.view
                    if view is not None:
                        problem = check_result_view(view, result)
                        if problem is not None:
                            # A bad view costs the chart, never the answer.
                            trace.event(
                                "result_view_rejected",
                                stage="answer",
                                metadata={"reason": problem},
                            )
                            view = None
                    return AgentResponse(
                        answer=summary if replace else answered.answer,
                        result_view=view,
                        sql=last_sql,
                        tables_used=tables_used,
                        **_result_evidence(result),
                        caveats=tuple(caveats),
                        confidence=tuple(confidence),
                        profile=request.profile,
                        request_id=request_id,
                        model_id=self._provider.model_id(request.profile),
                    )

                return self._refusal(
                    request,
                    request_id,
                    feedback or "The bounded retry limit was exhausted.",
                    sql=last_sql,
                    tables_used=tables_used,
                    result=result,
                    caveats=caveats,
                    confidence=confidence,
                )
        except LoopDeadlineExceeded:
            return self._refusal(
                request,
                request_id,
                f"The {request.profile} profile wall-clock limit was exhausted.",
                sql=last_sql,
                tables_used=tables_used,
                result=result,
                caveats=caveats,
                confidence=confidence,
            )
        except ToolCallError as exc:
            return self._tool_refusal(
                request,
                request_id,
                exc,
                sql=last_sql,
                confidence=confidence,
            )
        except ProviderError as exc:
            return self._refusal(
                request,
                request_id,
                str(exc),
                sql=last_sql,
                tables_used=tables_used,
                result=result,
                caveats=caveats,
                confidence=confidence,
                service_failure=exc.outage,
            )
        except Exception as exc:  # noqa: BLE001 - terminal infrastructure boundary
            return self._refusal(
                request,
                request_id,
                f"Agent infrastructure failed: {exc}",
                sql=last_sql,
                tables_used=tables_used,
                result=result,
                caveats=caveats,
                confidence=confidence,
                service_failure=_infrastructure_failure(exc),
            )

    async def _catalog_schemas(
        self,
        tools: AgentTools,
        catalog: Any,
        deadline: float,
    ) -> dict[str, TableSchema | None]:
        """Live schema per catalog table, or None where the read failed.

        One table with unavailable metadata must not block questions about the others,
        so a failed read is recorded (the tool error stays in the trace) and PLAN
        decides with what is left.
        """
        schemas: dict[str, TableSchema | None] = {}
        for table in catalog:
            try:
                schemas[table.table.casefold()] = await self._within(
                    deadline, tools.get_table_schema(table.table)
                )
            except ToolCallError:
                schemas[table.table.casefold()] = None
        return schemas

    async def _explore(
        self,
        tools: AgentTools,
        tables: tuple[str, ...],
        *,
        sample_tables: set[str],
        schemas: dict[str, TableSchema | None],
        request_id: str,
        profile: BudgetProfile,
        deadline: float,
    ) -> ExplorationContext:
        explored: list[dict[str, Any]] = []
        for table in tables:
            docs = await self._within(deadline, tools.get_model_docs(table))
            # Already read for PLAN; reuse it so EXPLORE sees the same schema. A table
            # whose read failed then gets one more try, and now a failure is fatal,
            # because the question depends on this table.
            schema = schemas.get(table.casefold()) or await self._within(
                deadline, tools.get_table_schema(table)
            )
            snapshots = await self._within(
                deadline, tools.get_table_snapshots(table, limit=2)
            )
            sample = None
            if table.casefold() in sample_tables:
                sampled = await self._within(
                    deadline,
                    tools.sample_rows(
                        table,
                        n=3,
                        request_id=request_id,
                        profile=profile,
                    ),
                )
                sample = sampled.model_dump(mode="json")
            explored.append(
                {
                    "table": table,
                    "live_schema": schema.model_dump(mode="json"),
                    "dbt_docs": docs.model_dump(mode="json"),
                    "recent_snapshots": snapshots.model_dump(mode="json"),
                    "sample": sample,
                }
            )
        return ExplorationContext(tables=tuple(explored))

    async def _llm(
        self,
        deadline: float,
        *,
        trace: AgentTrace,
        profile: BudgetProfile,
        stage: str,
        attempt: int | None,
        payload: dict[str, Any],
        output_type: type[Any],
    ) -> Any:
        rendered_prompt = prompt(stage, payload)
        started = trace.now()
        trace.event(
            "llm.started",
            status="started",
            stage=stage,
            attempt=attempt,
            metadata={
                "model_id": self._provider.model_id(profile),
                "output_type": output_type.__name__,
                "prompt_chars": len(rendered_prompt),
            },
            content={
                "system": SYSTEM_PROMPT,
                "prompt": rendered_prompt,
                "input": payload,
                "output_schema": output_type.model_json_schema(),
            },
        )
        try:
            generation = await self._within(
                deadline,
                self._provider.generate(
                    profile=profile,
                    stage=stage,
                    system=SYSTEM_PROMPT,
                    prompt=rendered_prompt,
                    output_type=output_type,
                ),
            )
        except Exception as exc:
            trace.event(
                "llm.completed",
                status="failed",
                stage=stage,
                attempt=attempt,
                duration_ms=elapsed_ms(started, trace.now),
                metadata={"error_type": type(exc).__name__},
                content={"error": exc},
            )
            raise
        usage = generation.usage
        trace.event(
            "llm.completed",
            status="succeeded",
            stage=stage,
            attempt=attempt,
            duration_ms=elapsed_ms(started, trace.now),
            metadata={
                "response_id": generation.response_id,
                "stop_reason": generation.stop_reason,
                "input_tokens": usage.input_tokens if usage else None,
                "output_tokens": usage.output_tokens if usage else None,
                "cache_creation_input_tokens": (
                    usage.cache_creation_input_tokens if usage else None
                ),
                "cache_read_input_tokens": (
                    usage.cache_read_input_tokens if usage else None
                ),
            },
            content={"output": generation.output},
        )
        return generation.output

    async def _within(self, deadline: float, operation: Any) -> Any:
        remaining = deadline - self._timer()
        if remaining <= 0:
            if hasattr(operation, "close"):
                operation.close()
            raise LoopDeadlineExceeded
        try:
            async with asyncio.timeout(remaining):
                return await operation
        except TimeoutError as exc:
            raise LoopDeadlineExceeded from exc

    @asynccontextmanager
    async def _session_within(
        self,
        deadline: float,
        trace: AgentTrace,
    ) -> AsyncIterator[AgentTools]:
        """Apply the remaining profile deadline to MCP setup, use, and teardown."""
        manager = self._gateway.session()
        started = trace.now()
        trace.event(
            "mcp.session.started",
            status="started",
            stage="mcp",
        )
        try:
            tools = await self._within(deadline, manager.__aenter__())
        except BaseException as exc:
            trace.event(
                "mcp.session.ready",
                status="failed",
                stage="mcp",
                duration_ms=elapsed_ms(started, trace.now),
                metadata={"error_type": type(exc).__name__},
                content={"error": exc},
            )
            raise
        trace.event(
            "mcp.session.ready",
            status="succeeded",
            stage="mcp",
            duration_ms=elapsed_ms(started, trace.now),
        )
        try:
            yield tools
        except BaseException:
            exc_type, exc, traceback = sys.exc_info()
            teardown_started = trace.now()
            try:
                suppressed = await self._within(
                    deadline,
                    manager.__aexit__(exc_type, exc, traceback),
                )
            except BaseException as teardown_exc:
                trace.event(
                    "mcp.session.closed",
                    status="failed",
                    stage="mcp",
                    duration_ms=elapsed_ms(teardown_started, trace.now),
                    metadata={"error_type": type(teardown_exc).__name__},
                    content={"error": teardown_exc},
                )
                # The MCP HTTP client runs inside a task group, which re-raises the
                # loop's own exception wrapped in an ExceptionGroup. Unwrap it so the
                # terminal handlers still see ProviderError/ToolCallError and the
                # refusal names the real cause instead of "unhandled errors in a
                # TaskGroup" (I23).
                if _sole_leaf(teardown_exc) is exc:
                    raise exc from None
                raise
            trace.event(
                "mcp.session.closed",
                status="succeeded",
                stage="mcp",
                duration_ms=elapsed_ms(teardown_started, trace.now),
                metadata={"suppressed_error": bool(suppressed)},
            )
            if not suppressed:
                raise
        else:
            teardown_started = trace.now()
            try:
                await self._within(deadline, manager.__aexit__(None, None, None))
            except BaseException as exc:
                trace.event(
                    "mcp.session.closed",
                    status="failed",
                    stage="mcp",
                    duration_ms=elapsed_ms(teardown_started, trace.now),
                    metadata={"error_type": type(exc).__name__},
                    content={"error": exc},
                )
                raise
            trace.event(
                "mcp.session.closed",
                status="succeeded",
                stage="mcp",
                duration_ms=elapsed_ms(teardown_started, trace.now),
            )

    @staticmethod
    def _plan_error(
        plan: PlanDecision,
        allowed: dict[str, str],
        profile: BudgetProfile,
    ) -> str | None:
        if not plan.reason.strip():
            return "PLAN returned an empty reason."
        if plan.disposition == "refuse":
            if plan.tables or plan.sample_tables:
                return "PLAN refusal included tables and was rejected as inconsistent."
            return None
        if not 1 <= len(plan.tables) <= MAX_PLAN_TABLES:
            return f"PLAN must select between one and {MAX_PLAN_TABLES} tables."
        normalized = [table.casefold() for table in plan.tables]
        if len(set(normalized)) != len(normalized) or any(
            table not in allowed for table in normalized
        ):
            return "PLAN selected an unknown or duplicate table."
        samples = [table.casefold() for table in plan.sample_tables]
        if (
            len(set(samples)) != len(samples)
            or any(table not in normalized for table in samples)
            or len(samples) > _PROFILE_SAMPLE_CAPS[profile]
        ):
            return "PLAN requested invalid or excessive row samples."
        return None

    @staticmethod
    def _draft_error(draft: SqlDraft) -> str | None:
        if not draft.sql.strip():
            return "DRAFT returned empty SQL."
        if not 1 <= len(draft.expected_columns) <= MAX_EXPECTED_COLUMNS:
            return (
                "DRAFT must declare between one and "
                f"{MAX_EXPECTED_COLUMNS} expected columns."
            )
        normalized = [column.casefold() for column in draft.expected_columns]
        if len(set(normalized)) != len(normalized):
            return "DRAFT declared duplicate expected columns."
        return None

    @staticmethod
    def _check_result(
        draft: SqlDraft,
        result: ExecutedQuery,
        *,
        planned_tables: tuple[str, ...],
    ) -> tuple[str | None, tuple[str, ...]]:
        passed = ["execution_succeeded"]
        actual_columns = tuple(column.casefold() for column in result.columns)
        expected_columns = tuple(column.casefold() for column in draft.expected_columns)
        if expected_columns != actual_columns:
            return (
                (
                    "CHECK failed: result columns do not exactly match the declared "
                    "expected columns."
                ),
                tuple(passed),
            )
        passed.append("result_shape_matches_draft")
        planned = {table.casefold() for table in planned_tables}
        executed_tables = {table.casefold() for table in result.tables}
        if not executed_tables or not executed_tables.issubset(planned):
            return (
                "CHECK failed: execution used a table outside the approved plan.",
                tuple(passed),
            )
        passed.append("execution_matches_planned_tables")
        if draft.expects_rows and not result.rows:
            return (
                (
                    "CHECK failed: the question implied data should exist but execution "
                    "returned no rows."
                ),
                tuple(passed),
            )
        passed.append("result_nonempty" if result.rows else "empty_result_allowed")
        passed.append("truncation_disclosed")
        return None, tuple(passed)

    @staticmethod
    def _can_redraft(exc: ToolCallError, attempt: int, maximum: int) -> bool:
        if attempt >= maximum or exc.code in ("BUDGET_EXCEEDED", "NO_DATA"):
            return False
        return exc.code != "ENGINE_ERROR" or exc.retryable

    @staticmethod
    def _tool_feedback(state: str, exc: ToolCallError) -> str:
        detail = f"{state} failed with {exc.code}: {exc.message}"
        return detail + (f" Hint: {exc.hint}" if exc.hint else "")

    @staticmethod
    def _result_payload(
        question: str,
        sql: str,
        exploration: ExplorationContext,
        result: ExecutedQuery,
    ) -> dict[str, Any]:
        return {
            "question": question,
            "sql": sql,
            "result": result.model_dump(mode="json"),
            "schemas_used": exploration.model_dump(mode="json"),
        }

    def _tool_refusal(
        self,
        request: AgentRequest,
        request_id: str,
        exc: ToolCallError,
        *,
        sql: str | None,
        confidence: list[str],
    ) -> AgentResponse:
        # The hosted tools word this one for the reader: the dates asked about have no data.
        no_data = exc.code == "NO_DATA"
        return self._refusal(
            request,
            request_id,
            exc.message if no_data else self._tool_feedback("MCP", exc),
            declined=no_data,
            sql=sql,
            confidence=confidence,
            service_failure=MCP_UNREACHABLE if exc.unreachable else None,
        )

    def _refusal(
        self,
        request: AgentRequest,
        request_id: str,
        reason: str,
        *,
        sql: str | None = None,
        tables_used: tuple[str, ...] = (),
        result: ExecutedQuery | None = None,
        caveats: list[str] | None = None,
        confidence: list[str] | None = None,
        service_failure: ServiceFailure | None = None,
        declined: bool = False,
    ) -> AgentResponse:
        return AgentResponse(
            refusal_reason=reason,
            declined=declined,
            sql=sql,
            tables_used=tables_used,
            **_result_evidence(result),
            caveats=tuple(caveats or ()),
            confidence=tuple(confidence or ()),
            service_failure=service_failure,
            profile=request.profile,
            request_id=request_id,
            model_id=self._provider.model_id(request.profile),
        )


MAX_BAR_ROWS = 30
_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}")


def _is_number(value: Any) -> bool:
    # Decimals arrive over MCP as JSON strings, so numeric strings count.
    if isinstance(value, bool):
        return False
    if isinstance(value, int | float):
        return True
    if isinstance(value, str):
        try:
            float(value)
        except ValueError:
            return False
        return True
    return False


def check_result_view(view: ResultView, result: ExecutedQuery | None) -> str | None:
    """Why the model's view does not fit the rows it describes, or None when it fits.

    The view only names columns; this checks the names exist and the values have the
    type the chart needs, so the UI never draws something the result cannot support.
    """
    if result is None or len(result.rows) < 2:
        return "a view needs at least two result rows"
    columns = list(result.columns)
    # `columns` orders the table under any view, a chart included.
    missing = [name for name in view.columns if name not in columns]
    if missing:
        return f"unknown columns: {', '.join(missing)}"
    if len(set(view.columns)) != len(view.columns):
        return "a column is listed twice"
    if view.kind == "table":
        return None
    if view.x is None or view.y is None:
        return f"a {view.kind} view needs both x and y"
    for name in (view.x, view.y):
        if name not in columns:
            return f"unknown column: {name}"
    xs = [row[columns.index(view.x)] for row in result.rows]
    ys = [row[columns.index(view.y)] for row in result.rows]
    if not all(value is None or _is_number(value) for value in ys) or all(
        value is None for value in ys
    ):
        return f"{view.y} is not numeric"
    if view.kind == "line":
        if not all(isinstance(value, str) and _ISO_DATE.match(value) for value in xs):
            return f"{view.x} is not a date column"
        if len(set(xs)) != len(xs):
            return f"{view.x} repeats a date; a line has one series"
    elif len(result.rows) > MAX_BAR_ROWS:
        return f"a bar view takes at most {MAX_BAR_ROWS} rows"
    return None


def _result_evidence(result: ExecutedQuery | None) -> dict[str, Any]:
    """The executed query's stats and rows, copied onto the terminal envelope.

    Refusals carry them too: a refused shape mismatch is easier to judge when you can see
    the rows that failed the check.
    """
    if result is None:
        return {"result_stats": None}
    return {
        "result_stats": result.stats,
        "result_columns": result.columns,
        "result_rows": result.rows,
        "result_truncated": result.truncated,
    }


def _live_columns(schema: TableSchema | None) -> dict[str, Any]:
    """PLAN's view of one table's columns. The unavailable case explains itself in the
    data rather than the prompt, so the healthy-path prompt stays unchanged."""
    if schema is None:
        return {
            "live_columns": None,
            "live_columns_status": (
                "temporarily unavailable; not evidence that the table lacks columns"
            ),
        }
    return {"live_columns": [column.name for column in schema.columns]}


MCP_UNREACHABLE = ServiceFailure(
    service="data",
    message=(
        "Couldn't reach the MCP data service. Check that "
        "python -m ai_agent.mcp_server --transport streamable-http is running."
    ),
    retryable=True,
)


def _infrastructure_failure(error: BaseException) -> ServiceFailure:
    """Classify an unexpected error: a connection failure is the MCP server being down
    (the agent talks to nothing else over the network but the model API, whose errors
    arrive as ProviderError); anything else is a fault in this process."""
    leaf = _sole_leaf(error)
    names = {cls.__name__ for cls in type(leaf).__mro__}
    if isinstance(leaf, OSError) or names & {"ConnectError", "ConnectTimeout", "TransportError"}:
        return MCP_UNREACHABLE
    return ServiceFailure(
        service="agent",
        message=(
            f"The agent hit an internal error ({type(leaf).__name__}). "
            "The service log and the trace have the details."
        ),
        retryable=True,
    )


def _sole_leaf(error: BaseException) -> BaseException:
    """Descend single-member exception groups to the one exception they carry."""
    # Duck-typed rather than isinstance(BaseExceptionGroup): ruff's configured target
    # predates the builtin, and only exception groups carry a tuple of `.exceptions`.
    while isinstance(children := getattr(error, "exceptions", None), tuple) and len(children) == 1:
        error = children[0]
    return error

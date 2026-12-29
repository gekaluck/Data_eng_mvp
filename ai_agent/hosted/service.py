"""The public site's HTTP service: live Ask, Market and the date of the data.

Anyone with the link can call this, so it differs from the local app in three ways: it
offers only these four routes, it always answers in Fast mode, and its replies and logs
never carry internal errors. Each question and its answer can be saved privately (D093). Rate limits and the spending cap sit outside this code, in
the Vercel firewall and the Anthropic workspace (docs/runbook.md).
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from time import perf_counter
from typing import Annotated, Any, Protocol
from urllib.parse import urlsplit

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, StringConstraints

from ai_agent.agent_service.contracts import (
    ANSWER_FIELDS,
    AgentRequest,
    AgentResponse,
)
from ai_agent.agent_service.loop import AgentLoop
from ai_agent.agent_service.provider import StructuredLlm
from ai_agent.agent_service.tracing import AgentTraceEntry
from ai_agent.agent_service.views import (
    CoinTrendView,
    MarketView,
    MarketViews,
    validate_coin_id,
    validate_window,
)
from ai_agent.hosted.gold_store import GoldUnavailable
from ai_agent.hosted.question_log import SaveQuestion
from ai_agent.hosted.tools import GoldRun, RunGateway
from ai_agent.mcp_server.audit import ExecuteAuditEntry, SampleAuditEntry

logger = logging.getLogger("ai_agent.hosted")

MAX_QUESTION_CHARS = 300
SAVE_SECONDS = 3  # the longest a visitor waits for their question to be saved
FAILED = "Couldn't answer that one. Try rewording it or asking something simpler."
UNAVAILABLE = (
    "Live questions aren't available right now. The recorded answers still work."
)
MARKET_UNAVAILABLE = "Market data isn't available right now."


class Store(Protocol):
    def current(self) -> GoldRun: ...


class Question(BaseModel):
    """The only thing a visitor chooses. Other fields, such as a mode, are ignored."""

    question: Annotated[
        str,
        StringConstraints(
            strip_whitespace=True, min_length=1, max_length=MAX_QUESTION_CHARS
        ),
    ]


class CostLog:
    """A trace sink that keeps token counts and failed steps, never any text."""

    level = "basic"

    def __init__(self) -> None:
        self.input_tokens = 0
        self.output_tokens = 0
        self.failed: list[str] = []

    def write(self, entry: AgentTraceEntry) -> None:
        self.input_tokens += entry.metadata.get("input_tokens") or 0
        self.output_tokens += entry.metadata.get("output_tokens") or 0
        if entry.status == "failed":
            error = entry.metadata.get("error_type") or entry.event
            self.failed.append(f"{entry.stage or 'request'}:{error}")


class AuditLog:
    """The required query audit, without the SQL: it can repeat the question."""

    def write(self, entry: SampleAuditEntry | ExecuteAuditEntry) -> None:
        logger.info(
            "query tool=%s outcome=%s rows=%d ms=%d code=%s",
            entry.tool,
            entry.outcome,
            entry.row_count,
            entry.elapsed_ms,
            entry.failure_code.value if entry.failure_code else None,
        )


def _from_this_site(request: Request) -> None:
    """Refuse calls made by other websites, which would spend the model budget."""
    origin = request.headers.get("origin")
    if origin is not None and urlsplit(origin).netloc != request.headers.get("host"):
        raise HTTPException(status_code=403, detail="Not allowed.")
    # Other sites can post plain text without asking the browser first; not JSON.
    content_type = request.headers.get("content-type", "").split(";")[0].strip()
    if content_type != "application/json":
        raise HTTPException(status_code=415, detail="Send JSON.")


def create_hosted_app(
    store: Store,
    provider: Callable[[], StructuredLlm],
    save: SaveQuestion | None = None,
) -> FastAPI:
    """Build the service. `provider` is called per question, so a missing key is not fatal."""
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    @app.exception_handler(RequestValidationError)
    async def invalid_input(request: Request, exc: RequestValidationError):
        return JSONResponse(
            {"message": f"Ask a question of up to {MAX_QUESTION_CHARS} characters."}
            if request.url.path == "/v1/questions"
            else {"detail": "Invalid request."},
            status_code=422,
        )

    @app.post("/v1/questions", dependencies=[Depends(_from_this_site)])
    async def answer_question(question: Question) -> dict[str, Any]:
        started = perf_counter()
        asked_at = datetime.now(UTC)
        costs = CostLog()
        run = response = None
        try:
            run = await asyncio.to_thread(store.current)
            agent = AgentLoop(provider(), RunGateway(run, AuditLog()), trace_sink=costs)
            response = await agent.answer(
                AgentRequest(question=question.question, profile="fast")
            )
            reply = _visitor_reply(response, run.latest_date)
        except Exception as exc:  # noqa: BLE001 - never expose internal errors to visitors
            costs.failed.append(f"service:{type(exc).__name__}")
            expected = isinstance(exc, GoldUnavailable | ValueError)
            reply = (
                {"outcome": "unavailable", "message": UNAVAILABLE}
                if expected
                else {"outcome": "failed", "message": FAILED}
            )
        processing_ms = round((perf_counter() - started) * 1000)
        answered_at = datetime.now(UTC)
        persistence_ms = None
        save_status = "disabled"
        if save is not None:
            record = {
                "question": question.question,
                "outcome": reply["outcome"],
                "data_as_of": run and run.latest_date,
                "gold_run": run and run.run,
                "prompt_version": response and response.prompt_version,
                "model": response and response.model_id,
                "sql": response and response.sql,
                "reason": reply.get("reason"),
                "answer": reply.get("answer"),
                "asked_at": asked_at.isoformat(timespec="milliseconds"),
                "answered_at": answered_at.isoformat(timespec="milliseconds"),
                "processing_ms": processing_ms,
                "duration_ms": processing_ms,  # v1 readers
                "input_tokens": costs.input_tokens,
                "output_tokens": costs.output_tokens,
                "failed": costs.failed,
            }
            saving = perf_counter()
            save_status = await _save(save, record)
            persistence_ms = round((perf_counter() - saving) * 1000)
        # The write duration is only known once the single S3 attempt ends.
        logger.info(
            "question outcome=%s ms=%d processing_ms=%d persistence_ms=%s save=%s "
            "input_tokens=%d output_tokens=%d failed=%s",
            reply["outcome"],
            round((perf_counter() - started) * 1000),
            processing_ms,
            persistence_ms,
            save_status,
            costs.input_tokens,
            costs.output_tokens,
            ",".join(costs.failed) or None,
        )
        return reply

    @app.get("/v1/data")
    async def data_date() -> dict[str, str]:
        async def read() -> dict[str, str]:
            run = await asyncio.to_thread(store.current)
            return {"data_as_of": run.latest_date}

        return await _view(read)

    async def views() -> MarketViews:
        run = await asyncio.to_thread(store.current)
        return MarketViews(RunGateway(run, AuditLog()))

    @app.get("/v1/views/market", response_model=MarketView)
    async def market(window: int = Query(14)) -> MarketView:
        _check(validate_window, window)

        async def read() -> MarketView:
            return await (await views()).market(window)

        return await _view(read)

    @app.get("/v1/views/coin", response_model=CoinTrendView)
    async def coin(
        coin: str = Query("bitcoin"), window: int = Query(14)
    ) -> CoinTrendView:
        _check(validate_window, window)
        _check(validate_coin_id, coin)

        async def read() -> CoinTrendView:
            return await (await views()).coin_trend(coin, window)

        return await _view(read)

    return app


async def _save(save: SaveQuestion, record: dict[str, Any]) -> str:
    """Save before replying, because Vercel may stop the function once it has replied."""
    try:
        await asyncio.wait_for(asyncio.to_thread(save, record), SAVE_SECONDS)
    except TimeoutError:
        logger.warning("question save timed out: write outcome unknown")
        return "timeout"
    except Exception as exc:  # noqa: BLE001 - storage failures must not lose the answer
        logger.warning("question not saved: %s", type(exc).__name__)
        return "failed"
    return "saved"


def _visitor_reply(response: AgentResponse, data_as_of: str) -> dict[str, Any]:
    """Keep the agent's own words only for an answer or a question it declined."""
    if response.answer is not None:
        fields = response.model_dump(mode="json", include=set(ANSWER_FIELDS))
        return {"outcome": "answered", "data_as_of": data_as_of, "answer": fields}
    if response.declined:
        return {
            "outcome": "declined",
            "data_as_of": data_as_of,
            "reason": response.refusal_reason,
        }
    failure = response.service_failure
    if failure is not None and failure.service != "agent":
        return {"outcome": "unavailable", "message": UNAVAILABLE}
    return {"outcome": "failed", "message": FAILED}


def _check(validate: Callable[[Any], Any], value: Any) -> None:
    """Turn the views' own message about a bad window or coin into a 422."""
    try:
        validate(value)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


async def _view(read: Callable[[], Awaitable[Any]]) -> Any:
    try:
        return await read()
    except Exception as exc:
        logger.warning("market failed: %s", type(exc).__name__)
        raise HTTPException(status_code=503, detail=MARKET_UNAVAILABLE) from exc

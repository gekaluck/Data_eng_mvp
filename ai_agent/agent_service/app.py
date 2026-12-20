"""Loopback HTTP frontend for the owned one-shot analytics agent."""

import argparse
import logging
import os
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import PlainTextResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from ai_agent.agent_service.contracts import FAST_MODEL_ID, AgentRequest, AgentResponse
from ai_agent.agent_service.health import HealthView, HealthViews
from ai_agent.agent_service.loop import AgentLoop, _sole_leaf
from ai_agent.agent_service.mcp_tools import (
    DEFAULT_MCP_URL,
    McpHttpGateway,
    ToolCallError,
)
from ai_agent.agent_service.overview import MarketOverview, MarketOverviews
from ai_agent.agent_service.provider import AnthropicStructuredLlm, ProviderError
from ai_agent.agent_service.tracing import JsonlAgentTrace
from ai_agent.agent_service.views import (
    CoinTrendView,
    MarketView,
    MarketViews,
)

DEFAULT_AGENT_HOST = "127.0.0.1"
DEFAULT_AGENT_PORT = 8010
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
# The local web UI: plain HTML/CSS/JS with no build step, served by this same app so it
# shares the loopback bind and needs no CORS (D049).
UI_DIR = Path(__file__).parent / "ui"
logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class AgentHttpSettings:
    """Validated local-only HTTP settings for the trusted-user threat model."""

    host: str = DEFAULT_AGENT_HOST
    port: int = DEFAULT_AGENT_PORT

    def __post_init__(self) -> None:
        if self.host not in _LOOPBACK_HOSTS:
            raise ValueError(
                "AI agent HTTP currently supports loopback hosts only; remote exposure "
                "requires authentication and a revised threat model."
            )
        if not isinstance(self.port, int) or isinstance(self.port, bool):
            raise TypeError("AI agent HTTP port must be an integer.")
        if not 1 <= self.port <= 65_535:
            raise ValueError("AI agent HTTP port must be between 1 and 65535.")

    @classmethod
    def from_env(cls) -> "AgentHttpSettings":
        try:
            port = int(os.getenv("AI_AGENT_PORT", str(DEFAULT_AGENT_PORT)))
        except ValueError as exc:
            raise ValueError("AI_AGENT_PORT must be an integer.") from exc
        return cls(host=os.getenv("AI_AGENT_HOST", DEFAULT_AGENT_HOST), port=port)


def build_agent_loop() -> AgentLoop:
    """Compose the production loop without starting a server or making API calls."""
    return AgentLoop(
        AnthropicStructuredLlm.from_env(),
        McpHttpGateway.from_env(),
        trace_sink=JsonlAgentTrace.from_env(),
    )


def create_app(
    agent: Any | None = None,
    views: Any | None = None,
    health_views: Any | None = None,
    overviews: Any | None = None,
) -> FastAPI:
    """Create an injectable FastAPI app; one POST always reaches a terminal envelope."""
    service = agent if agent is not None else build_agent_loop()
    # Fixed Market-page queries (D052). Constructing the gateway opens no connection.
    market_views = views if views is not None else MarketViews(McpHttpGateway.from_env())
    # Fixed Data health queries (D055), over the same gateway settings.
    data_health = (
        health_views if health_views is not None else HealthViews(McpHttpGateway.from_env())
    )
    # The Market page's written overview (D061). The provider is built on the first write.
    market_overviews = (
        overviews
        if overviews is not None
        else MarketOverviews(market_views, AnthropicStructuredLlm.from_env, FAST_MODEL_ID)
    )
    app = FastAPI(
        title="Crypto Lakehouse Agent",
        version="1.0.0",
        description=(
            "Local one-shot natural-language analytics over the governed "
            "Gold MCP layer."
        ),
    )

    @app.middleware("http")
    async def reject_non_loopback_host(request: Request, call_next):
        # The loopback bind keeps other machines out, but a browser page from any site
        # can rebind its own hostname to 127.0.0.1 (DNS rebinding) and then be
        # "same-origin" with this app, able to spend model budget and read Gold rows.
        # Requiring a loopback Host header closes that, matching the MCP frontend's
        # allowed-host check. urlsplit parses "[::1]:8010" correctly.
        hostname = urlsplit("//" + request.headers.get("host", "")).hostname
        if hostname not in _LOOPBACK_HOSTS:
            return PlainTextResponse("Invalid host header", status_code=400)
        response = await call_next(request)
        if request.url.path.startswith("/ui/"):
            # Revalidate every load (a cheap 304 on loopback). Without a policy the
            # browser guesses a lifetime and keeps running old scripts after an update.
            response.headers["Cache-Control"] = "no-cache"
        return response

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/v1/questions", response_model=AgentResponse)
    async def answer_question(request: AgentRequest) -> AgentResponse:
        return await service.answer(request)

    @app.get("/v1/views/market", response_model=MarketView)
    async def market_view(
        window: int = Query(14, description="Days, counted back from the latest snapshot"),
    ) -> MarketView:
        return await _run_view(lambda: market_views.market(window))

    @app.get("/v1/views/coin", response_model=CoinTrendView)
    async def coin_view(
        coin: str = Query("bitcoin", description="CoinCap coin id, e.g. bitcoin"),
        window: int = Query(14, description="Days, counted back from the latest snapshot"),
    ) -> CoinTrendView:
        return await _run_view(lambda: market_views.coin_trend(coin, window))

    @app.get("/v1/views/overview", response_model=MarketOverview)
    async def read_overview(
        window: int = Query(1, description="Days, counted back from the latest snapshot"),
    ) -> MarketOverview:
        # Never calls the model: the saved overview for the current data, or not_written.
        return await _run_view(lambda: market_overviews.read(window))

    @app.post("/v1/views/overview", response_model=MarketOverview)
    async def write_overview(
        window: int = Query(1, description="Days, counted back from the latest snapshot"),
        retry: bool = Query(False, description="Replace a saved rejection"),
    ) -> MarketOverview:
        # One model call at most, and none when this data already has a saved overview.
        return await _run_view(lambda: market_overviews.write(window, retry=retry))

    @app.get("/v1/views/health", response_model=HealthView)
    async def health_view() -> HealthView:
        return await _run_view(data_health.health)

    @app.get("/", include_in_schema=False)
    async def root() -> RedirectResponse:
        return RedirectResponse("/ui/")

    app.mount("/ui", StaticFiles(directory=UI_DIR, html=True), name="ui")

    return app


async def _run_view(load):
    """Map view failures to HTTP: bad input is the caller's (422), MCP trouble is 503.

    Errors raised inside the MCP client session can arrive wrapped in an exception
    group, so the single underlying error is unwrapped first (as the loop does).
    """
    try:
        return await load()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except Exception as exc:  # every data failure becomes a visible 503
        leaf = _sole_leaf(exc)
        if isinstance(leaf, ToolCallError):
            detail = f"The data service refused or failed ({leaf.code}): {leaf.message}"
        elif isinstance(leaf, ProviderError):
            logger.warning("Model call for a UI view failed: %s", leaf)
            # The readable outage when the API call failed (a bad key, a rate limit),
            # never the raw SDK payload; the log above keeps that.
            detail = (
                leaf.outage.message
                if leaf.outage
                else "The model couldn't write this overview. Try again later."
            )
        else:
            logger.exception("UI view failed")
            detail = (
                "Couldn't reach the MCP data service at "
                f"{os.getenv('AI_MCP_URL', DEFAULT_MCP_URL)} ({type(leaf).__name__})."
            )
        raise HTTPException(status_code=503, detail=detail) from exc


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    settings = AgentHttpSettings.from_env()
    parser = argparse.ArgumentParser(
        description="Run the local one-shot AI agent service."
    )
    parser.add_argument("--host", default=settings.host)
    parser.add_argument("--port", type=int, default=settings.port)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    settings = AgentHttpSettings(host=args.host, port=args.port)
    import uvicorn

    uvicorn.run(create_app(), host=settings.host, port=settings.port)

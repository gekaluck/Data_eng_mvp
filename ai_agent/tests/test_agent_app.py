"""Tests for the loopback FastAPI agent frontend."""

import asyncio
import json
import re
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError

from ai_agent.agent_service.app import AgentHttpSettings, create_app, parse_args
from ai_agent.agent_service.contracts import AgentResponse


class FakeAgent:
    def __init__(self):
        self.requests = []

    async def answer(self, request):
        self.requests.append(request)
        return AgentResponse(
            answer="BTC is available.",
            sql="SELECT 'BTC' AS symbol",
            confidence=("execution_succeeded",),
            profile=request.profile,
            request_id=request.request_id or "generated-id",
            model_id="claude-sonnet-5-5",
        )


async def request(app, method, path, **kwargs):
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://127.0.0.1:8010",
    ) as client:
        return await client.request(method, path, **kwargs)


def test_health_and_question_endpoint_return_typed_contracts():
    agent = FakeAgent()
    app = create_app(agent)

    health, response = asyncio.run(_health_and_question(app))

    assert health.json() == {"status": "ok"}
    assert response.status_code == 200
    payload = response.json()
    assert payload["answer"] == "BTC is available."
    assert payload["refusal_reason"] is None
    assert payload["model_id"] == "claude-sonnet-5-5"
    assert agent.requests[0].question == "Which symbols are available?"


async def _health_and_question(app):
    health = await request(app, "GET", "/health")
    response = await request(
        app,
        "POST",
        "/v1/questions",
        json={
            "question": "Which symbols are available?",
            "profile": "fast",
            "request_id": "request-1",
        },
    )
    return health, response


def test_question_endpoint_rejects_invalid_profile_and_extra_fields():
    app = create_app(FakeAgent())

    invalid_profile, extra = asyncio.run(_invalid_requests(app))

    assert invalid_profile.status_code == 422
    assert extra.status_code == 422

    whitespace = asyncio.run(
        request(
            app,
            "POST",
            "/v1/questions",
            json={"question": "   ", "profile": "fast"},
        )
    )
    assert whitespace.status_code == 422


async def _invalid_requests(app):
    invalid_profile = await request(
        app,
        "POST",
        "/v1/questions",
        json={"question": "Question", "profile": "unbounded"},
    )
    extra = await request(
        app,
        "POST",
        "/v1/questions",
        json={"question": "Question", "unexpected": True},
    )
    return invalid_profile, extra


def test_http_settings_are_loopback_only(monkeypatch):
    assert AgentHttpSettings(host="localhost", port=8010).host == "localhost"

    for host in ("0.0.0.0", "example.com"):
        try:
            AgentHttpSettings(host=host)
        except ValueError as exc:
            assert "loopback" in str(exc)
        else:
            raise AssertionError(f"Expected {host} to be rejected")

    monkeypatch.setenv("AI_AGENT_HOST", "127.0.0.1")
    monkeypatch.setenv("AI_AGENT_PORT", "8123")
    assert AgentHttpSettings.from_env().port == 8123


def test_cli_overrides_are_revalidated(monkeypatch):
    monkeypatch.delenv("AI_AGENT_HOST", raising=False)
    monkeypatch.delenv("AI_AGENT_PORT", raising=False)

    args = parse_args(["--host", "localhost", "--port", "8123"])

    assert AgentHttpSettings(host=args.host, port=args.port).port == 8123


def test_terminal_envelope_rejects_blank_outcomes():
    for kwargs in ({"answer": "   "}, {"refusal_reason": "\t"}):
        try:
            AgentResponse(
                **kwargs,
                profile="fast",
                request_id="request-1",
                model_id="claude-sonnet-5-5",
            )
        except ValidationError:
            pass
        else:
            raise AssertionError("Expected blank terminal text to be rejected")


class RowsAgent:
    """Returns an answer carrying the result evidence the web UI renders."""

    async def answer(self, request):
        return AgentResponse(
            answer="Bitcoin was $65,000.",
            sql="SELECT price_usd FROM gold.crypto_dbt.daily_snapshot",
            result_columns=("snapshot_date", "price_usd", "price_change_pct"),
            result_rows=(("2026-08-05", "65000.12", None),),
            result_truncated=False,
            profile=request.profile,
            request_id=request.request_id or "generated-id",
            model_id="claude-sonnet-5-5",
        )


def test_question_envelope_carries_result_rows_as_json():
    app = create_app(RowsAgent())

    response = asyncio.run(
        request(app, "POST", "/v1/questions", json={"question": "Bitcoin price?"})
    )

    payload = response.json()
    assert payload["result_columns"] == ["snapshot_date", "price_usd", "price_change_pct"]
    # Nulls survive as JSON null: the UI must be able to show "no previous day" (D025).
    assert payload["result_rows"] == [["2026-08-05", "65000.12", None]]
    assert payload["result_truncated"] is False


def test_envelope_defaults_to_no_rows_when_nothing_ran():
    envelope = AgentResponse(
        refusal_reason="Out of scope.",
        profile="fast",
        request_id="request-1",
        model_id="claude-sonnet-5-5",
    )

    assert envelope.result_columns == ()
    assert envelope.result_rows == ()
    assert envelope.result_truncated is False


def test_root_redirects_to_the_bundled_web_ui():
    app = create_app(FakeAgent())

    root, page, script, styles = asyncio.run(_ui_requests(app))

    assert root.status_code in (302, 307)
    assert root.headers["location"] == "/ui/"
    assert page.status_code == 200
    assert page.headers["content-type"].startswith("text/html")
    assert '<script type="module" src="app.js"></script>' in page.text
    assert script.status_code == 200
    # The page talks only to its own origin; no external URLs or CDNs.
    assert '"/v1/questions"' in script.text
    assert "http://" not in script.text and "https://" not in script.text
    assert "https://" not in page.text
    # Model and data text must never be parsed as HTML.
    assert "innerHTML" not in script.text
    assert styles.status_code == 200


@pytest.mark.parametrize(
    "script_name",
    [
        "app.js", "main.js", "market.js", "market-data.js", "charts.js",
        "dom.js", "health.js", "format.js", "results.js", "overview.js",
        "history.js", "about.js", "about-facts.js", "demo.js", "demo-data.js",
        "tour.js", "tour-memory.js", "local-tour.js", "tabs.js", "answer.js", "market-source.js",
    ],
)
def test_every_ui_script_is_served_local_only_and_never_parses_html(script_name):
    app = create_app(FakeAgent())

    script = asyncio.run(request(app, "GET", f"/ui/{script_name}"))

    assert script.status_code == 200
    # The SVG namespace is an identifier, not a request; anything else is a fetch target.
    text = script.text.replace('"http://www.w3.org/2000/svg"', "")
    assert "http://" not in text and "https://" not in text
    assert "innerHTML" not in text and "insertAdjacentHTML" not in text
    # The browser revalidates instead of running a stale copy after an update.
    assert script.headers["cache-control"] == "no-cache"


def test_ui_font_is_bundled_with_its_licence():
    app = create_app(FakeAgent())

    styles = asyncio.run(request(app, "GET", "/ui/styles.css"))
    font = asyncio.run(request(app, "GET", "/ui/fonts/archivo-latin.woff2"))
    licence = asyncio.run(request(app, "GET", "/ui/fonts/OFL.txt"))

    assert 'url("fonts/archivo-latin.woff2")' in styles.text
    assert "http://" not in styles.text and "https://" not in styles.text
    assert font.status_code == 200 and font.content.startswith(b"wOF2")
    assert "SIL Open Font License" in licence.text


def test_ui_page_ids_are_unique():
    """getElementById returns the first match, so a repeated id silently binds the wrong
    element. The Ask button once shared "ask" with the Ask view, and every question
    replaced the whole view with the button's label (I36)."""
    app = create_app(FakeAgent())

    page = asyncio.run(request(app, "GET", "/ui/"))

    ids = re.findall(r'\bid="([^"]+)"', page.text)
    assert ids
    assert sorted(ids) == sorted(set(ids)), [i for i in set(ids) if ids.count(i) > 1]


def test_ask_guide_matches_gold_allow_list():
    """The public table guide must stay in sync with what the agent can read."""
    config = Path(__file__).resolve().parents[2] / "config" / "ai-agent" / "allowed-tables.json"
    allowed = json.loads(config.read_text(encoding="utf-8"))["tables"]
    page = asyncio.run(request(create_app(FakeAgent()), "GET", "/ui/"))
    guide = re.findall(r"<dt><code>([^<]+)</code></dt>", page.text)
    assert sorted(guide) == sorted(name.split(".")[-1] for name in allowed)


async def _ui_requests(app):
    root = await request(app, "GET", "/", follow_redirects=False)
    page = await request(app, "GET", "/ui/")
    script = await request(app, "GET", "/ui/app.js")
    styles = await request(app, "GET", "/ui/styles.css")
    return root, page, script, styles


def test_non_loopback_host_header_is_rejected():
    """DNS-rebinding guard: a page served from another hostname can't reach the agent."""
    app = create_app(FakeAgent())

    async def send(host):
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url=f"http://{host}"
        ) as client:
            return await client.post("/v1/questions", json={"question": "Q?"})

    for host in ("evil.example:8010", "testserver", "0.0.0.0:8010"):
        assert asyncio.run(send(host)).status_code == 400
    for host in ("127.0.0.1:8010", "localhost:8010", "[::1]:8010"):
        assert asyncio.run(send(host)).status_code == 200

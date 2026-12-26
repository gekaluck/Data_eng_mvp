"""What a visitor can send to the hosted service, and what they can get back."""

import asyncio
import logging

import pytest
from httpx import ASGITransport, AsyncClient

from ai_agent.agent_service.contracts import (
    ANSWER_FIELDS,
    AnswerDecision,
    PlanDecision,
    ServiceFailure,
    SqlDraft,
)
from ai_agent.agent_service.provider import ProviderError
from ai_agent.hosted.gold_store import GoldUnavailable
from ai_agent.hosted.service import create_hosted_app
from ai_agent.hosted.tools import open_run
from ai_agent.tests.test_agent_loop import FakeProvider

DAILY = "gold.crypto_dbt.daily_snapshot"
QUESTION = "Which coins are in the data QUESTION-MARKER?"
SQL = f"SELECT DISTINCT coin_id FROM {DAILY} ORDER BY coin_id"
FAILED = "Couldn't answer that one. Try rewording it or asking something simpler."
UNAVAILABLE = (
    "Live questions aren't available right now. The recorded answers still work."
)
SECRET = "SECRET-MARKER"


class OneRunStore:
    def __init__(self, run):
        self.run = run
        self.asked = 0

    def current(self):
        self.asked += 1
        return self.run


class EmptyStore:
    def current(self):
        raise GoldUnavailable(SECRET)


@pytest.fixture
def store(export):
    run = open_run(export[0])
    yield OneRunStore(run)
    run.connection.close()


def plan(disposition="answer", reason="ok"):
    tables = (DAILY,) if disposition == "answer" else ()
    return PlanDecision(
        disposition=disposition, reason=reason, tables=tables, sample_tables=()
    )


def answering(sql=SQL):
    return FakeProvider(
        plan=[plan()],
        draft=[
            SqlDraft(
                sql=sql, rationale="r", expected_columns=("coin_id",), expects_rows=True
            )
        ],
        answer=[AnswerDecision(answer="Three coins.", caveats=())],
    )


def send(app, method, path, **kwargs):
    async def go():
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="https://site.example") as c:
            return await c.request(method, path, **kwargs)

    return asyncio.run(go())


def ask(store, provider, body=None, **kwargs):
    factory = provider if callable(provider) else lambda: provider
    app = create_hosted_app(store, factory)
    return send(
        app, "POST", "/v1/questions", json=body or {"question": QUESTION}, **kwargs
    )


def test_an_answer_carries_its_evidence_and_data_date(store):
    reply = ask(store, answering())
    assert reply.status_code == 200
    body = reply.json()
    assert set(body) == {"outcome", "data_as_of", "answer"}
    assert body["outcome"] == "answered"
    assert body["data_as_of"] == "2026-12-24"
    # No request id or model id.
    assert set(body["answer"]) == set(ANSWER_FIELDS)
    assert body["answer"]["result_rows"] == [["bitcoin"], ["ethereum"], ["solana"]]


def test_a_declined_question_gives_the_agents_reason(store):
    provider = FakeProvider(plan=[plan("refuse", "The data has no news.")])
    assert ask(store, provider).json() == {
        "outcome": "declined",
        "data_as_of": "2026-12-24",
        "reason": "The data has no news.",
    }


def test_a_date_without_data_is_explained_after_one_paid_draft(store):
    sql = f"SELECT coin_id FROM {DAILY} WHERE snapshot_date = DATE '2026-05-15'"
    provider = answering(sql)  # A second draft would find no reply left and fail.
    assert ask(store, provider).json() == {
        "outcome": "declined",
        "data_as_of": "2026-12-24",
        "reason": "There's no data for May 15, 2026. "
        "The nearest day with data is October 25, 2026.",
    }


def test_a_failed_attempt_has_one_plain_message(store):
    provider = FakeProvider(plan=[ProviderError(SECRET)])
    reply = ask(store, provider)
    assert reply.json() == {"outcome": "failed", "message": FAILED}


def test_a_model_outage_says_live_questions_are_unavailable(store):
    outage = ServiceFailure(service="model", message=SECRET, retryable=False)
    provider = FakeProvider(plan=[ProviderError(SECRET, outage=outage)])
    reply = ask(store, provider)
    assert reply.json() == {"outcome": "unavailable", "message": UNAVAILABLE}


def test_a_bug_on_one_question_does_not_say_the_feature_is_down(store):
    outage = ServiceFailure(service="agent", message=SECRET, retryable=False)
    provider = FakeProvider(plan=[ProviderError(SECRET, outage=outage)])
    reply = ask(store, provider)
    assert reply.json() == {"outcome": "failed", "message": FAILED}


def test_missing_data_or_model_key_says_unavailable(store):
    def no_key():
        raise ValueError(SECRET)

    expected = {"outcome": "unavailable", "message": UNAVAILABLE}
    assert ask(EmptyStore(), answering()).json() == expected
    assert ask(store, no_key).json() == expected


def test_internal_text_never_reaches_a_visitor_or_the_log(store, caplog):
    caplog.set_level(logging.DEBUG)

    def broken():
        raise RuntimeError(SECRET)

    outage = ServiceFailure(service="model", message=SECRET, retryable=False)
    bodies = [
        ask(EmptyStore(), answering()).text,
        ask(store, broken).text,
        ask(store, FakeProvider(plan=[ProviderError(SECRET, outage=outage)])).text,
        ask(store, FakeProvider(plan=[RuntimeError(SECRET)])).text,
        ask(store, answering(f"SELECT '{SECRET}' FROM silver.x.y")).text,
    ]
    assert SECRET not in "".join(bodies)
    ours = [r.getMessage() for r in caplog.records if r.name.startswith("ai_agent")]
    assert len(ours) >= len(bodies)
    assert SECRET not in "".join(ours)


def test_the_log_has_costs_but_not_the_question_or_sql(store, caplog):
    caplog.set_level(logging.DEBUG)
    ask(store, answering())
    ours = [r.getMessage() for r in caplog.records if r.name.startswith("ai_agent")]
    text = "\n".join(ours)
    assert "outcome=answered" in text
    assert "input_tokens=30 output_tokens=15" in text
    assert "QUESTION-MARKER" not in text
    assert "SELECT" not in text


def test_the_browser_cannot_choose_the_mode(store):
    provider = answering()
    reply = ask(store, provider, {"question": QUESTION, "profile": "thorough"})
    assert reply.json()["answer"]["profile"] == "fast"
    assert {call["profile"] for call in provider.calls} == {"fast"}


@pytest.mark.parametrize("question", ["x" * 301, "   ", "", None])
def test_unusable_questions_cost_nothing(store, question):
    provider = answering()
    reply = ask(store, provider, {"question": question})
    assert reply.status_code == 422
    assert reply.json() == {"message": "Ask a question of up to 300 characters."}
    assert provider.calls == []


def test_a_300_character_question_is_accepted(store):
    assert ask(store, answering(), {"question": "x" * 300}).status_code == 200


def test_other_websites_cannot_spend_the_budget(store):
    provider = answering()
    for origin in ("https://other.example", "null", "https://site.example.evil.example"):
        reply = ask(store, provider, headers={"Origin": origin})
        assert reply.status_code == 403
    app = create_hosted_app(store, lambda: provider)
    body = f'{{"question": "{QUESTION}"}}'
    reply = send(
        app,
        "POST",
        "/v1/questions",
        content=body,
        headers={"Content-Type": "text/plain"},
    )
    assert reply.status_code == 415
    assert provider.calls == []
    own = ask(store, provider, headers={"Origin": "https://site.example"})
    assert own.status_code == 200


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/docs"),
        ("GET", "/openapi.json"),
        ("GET", "/redoc"),
        ("POST", "/v1/views/overview"),
        ("GET", "/v1/views/health"),
    ],
)
def test_nothing_else_is_exposed(store, method, path):
    app = create_hosted_app(store, answering)
    assert send(app, method, path).status_code == 404


def test_the_data_date_is_served_without_the_model(store):
    app = create_hosted_app(store, lambda: pytest.fail("called the model"))
    assert send(app, "GET", "/v1/data").json() == {"data_as_of": "2026-12-24"}
    empty = create_hosted_app(EmptyStore(), lambda: pytest.fail("called the model"))
    reply = send(empty, "GET", "/v1/data")
    assert reply.status_code == 503
    assert SECRET not in reply.text


def test_market_reports_bad_input_and_missing_data(store):
    app = create_hosted_app(store, answering)
    assert send(app, "GET", "/v1/views/market?window=7").status_code == 422
    assert send(app, "GET", "/v1/views/coin?coin=a'b&window=14").status_code == 422
    empty = create_hosted_app(EmptyStore(), answering)
    for path in ("/v1/views/market?window=14", "/v1/views/coin?coin=bitcoin&window=14"):
        reply = send(empty, "GET", path)
        assert reply.status_code == 503
        assert reply.json() == {"detail": "Market data isn't available right now."}


def test_a_market_failure_hides_its_cause(store, monkeypatch):
    async def broken(self, days):
        raise ValueError(SECRET)

    monkeypatch.setattr("ai_agent.hosted.service.MarketViews.market", broken)
    reply = send(create_hosted_app(store, answering), "GET", "/v1/views/market")
    assert reply.status_code == 503
    assert SECRET not in reply.text


def test_one_request_uses_one_run(store):
    """A refresh midway must not mix two uploads in one answer."""
    ask(store, answering())
    assert store.asked == 1

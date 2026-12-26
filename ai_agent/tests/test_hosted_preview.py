"""The local preview, which can stand in for every live reply without a model key."""

import asyncio

import pytest
from httpx import ASGITransport, AsyncClient

from ai_agent.hosted.preview import create_preview


def send(app, method, path, **kwargs):
    async def go():
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://127.0.0.1") as c:
            return await c.request(method, path, **kwargs)

    return asyncio.run(go())


@pytest.fixture
def app(export, tmp_path):
    return create_preview(export[0], tmp_path / "site", fake_answers=True, delay=0)


def test_it_serves_the_page_and_the_data_date(app):
    assert "Market Trace" in send(app, "GET", "/").text
    assert send(app, "GET", "/live-ask.js").status_code == 200
    assert send(app, "GET", "/v1/data").json() == {"data_as_of": "2026-12-24"}


@pytest.mark.parametrize(
    ("question", "status", "outcome"),
    [
        ("Which five coins are largest?", 200, "answered"),
        ("please refuse", 200, "declined"),
        ("please fail", 200, "failed"),
        ("go down", 200, "unavailable"),
    ],
)
def test_fake_answers_cover_each_outcome(app, question, status, outcome):
    reply = send(app, "POST", "/v1/questions", json={"question": question})
    assert (reply.status_code, reply.json()["outcome"]) == (status, outcome)


def test_a_fake_rate_limit_is_not_json(app):
    reply = send(app, "POST", "/v1/questions", json={"question": "limit me"})
    assert reply.status_code == 429
    assert reply.headers["content-type"].startswith("text/html")

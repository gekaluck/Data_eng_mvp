"""Tests for the Market page's written overview (D061)."""

import asyncio
import json

import pytest
from httpx import ASGITransport, AsyncClient

from ai_agent.agent_service.contracts import ServiceFailure
from ai_agent.agent_service.app import create_app
from ai_agent.agent_service.overview import (
    MarketOverviews,
    OverviewDecision,
    check_overview,
    market_facts,
    money,
    pct,
)
from ai_agent.agent_service.provider import LlmGeneration, LlmUsage, ProviderError
from ai_agent.agent_service.views import MarketView, ViewTable

LATEST_COLUMNS = ("snapshot_date", "coin_id", "symbol", "name", "price_usd",
                  "price_change_pct", "market_cap_usd", "volume_usd_24hr", "mc_rank_diff_14d")
LATEST_ROWS = (
    ("2026-12-14", "bitcoin", "BTC", "Bitcoin", 60000.0, -2.5, 1.2e12, 4.0e10, 0),
    ("2026-12-14", "ethereum", "ETH", "Ethereum", 3000.0, 4.25, 2.0e11, 2.0e10, 2),
    ("2026-12-14", "monero", "XMR", "Monero", 150.0, -12.0, 3.0e9, None, -3),
    ("2026-12-14", "tether", "USDT", "Tether USDt", 1.0, 0.0, 1.7e11, 6.0e10, None),
)
CHANGE = ViewTable(
    columns=("coin_id", "symbol", "name", "first_date", "last_date", "change_pct"),
    rows=(
        ("ethereum", "ETH", "Ethereum", "2026-12-01", "2026-12-14", 8.0),
        ("bitcoin", "BTC", "Bitcoin", "2026-12-01", "2026-12-14", -5.0),
        # One observation in the window: not a move, so not counted either way.
        ("monero", "XMR", "Monero", "2026-12-14", "2026-12-14", 0.0),
        ("tether", "USDT", "Tether USDt", "2026-12-01", "2026-12-14", 0.0),
    ),
)
TREND = ViewTable(
    columns=("snapshot_date", "market_cap_usd", "coins", "same_coins_latest_cap_usd"),
    rows=(
        ("2026-12-01", 2.0e12, 3, 1.57e12),  # Monero missing that day, so left out of both
        ("2026-12-02", 1.5e12, 4, 1.573e12),
        ("2026-12-14", 1.573e12, 4, 1.573e12),
    ),
)


def market(days=1, latest_rows=LATEST_ROWS):
    return MarketView(
        window_days=days,
        anchor_date="2026-12-14",
        window_start="2026-12-14" if days == 1 else "2026-12-01",
        latest=ViewTable(columns=LATEST_COLUMNS, rows=latest_rows),
        change=CHANGE if days > 1 else None,
        market_trend=TREND if days > 1 else None,
        caveats=(),
        request_id="ui-view-market-test",
    )


def test_formats_match_the_page():
    assert money(1.573e12) == "$1.57T"
    assert money(4.0e10) == "$40.0B"
    assert money(3.2e6) == "$3.2M"
    assert money(60000) == "$60,000"
    assert money(1.0) == "$1.00"
    assert pct(4.25) == "+4.25%"
    assert pct(-12.04) == "\u221212.0%"  # the page's minus sign, not a hyphen
    assert pct(0.001) == "0.00%"  # no sign on a value that rounds to zero


def test_latest_day_facts_are_the_page_figures_formatted():
    facts = market_facts(market(1))

    assert facts["window"] == "latest day"
    assert facts["data_through"] == "Dec 14"
    assert facts["total_market_cap"] == "$1.57T"
    assert facts["total_24h_volume"] == "$120.0B"  # Monero's missing volume is skipped
    assert facts["breadth"] == {"up": 1, "down": 2, "flat": 1, "no_comparable_price": 0}
    assert facts["biggest_gains"] == [{"coin": "Ethereum (ETH)", "change": "+4.25%"}]
    assert facts["biggest_losses"] == [
        {"coin": "Monero (XMR)", "change": "\u221212.0%"},
        {"coin": "Bitcoin (BTC)", "change": "\u22122.50%"},
    ]
    assert facts["rank_moves"] == {
        "period": "last 14 days",
        "climbed": [{"coin": "Ethereum (ETH)", "places": 2}],
        "fell": [{"coin": "Monero (XMR)", "places": 3}],
    }
    assert "market_cap_change" not in facts and "days_with_data" not in facts


def test_window_facts_use_first_available_prices_and_the_same_coins_cap():
    facts = market_facts(market(14))

    assert facts["window"] == "last 14 days"
    assert facts["breadth"] == {"up": 1, "down": 1, "flat": 1, "no_comparable_price": 1}
    assert facts["biggest_gains"] == [
        {"coin": "Ethereum (ETH)", "change": "+8.00%", "since": "Dec 1"}
    ]
    assert facts["days_with_data"] == "3 of 14"
    # Dec 1 had three of the four coins. Those three are compared with themselves; starting
    # from the first full day (Dec 2) would report +4.87% for a window that fell (I45).
    assert facts["market_cap_change"] == {
        "since": "Dec 1", "change": "\u221221.5%", "coins_compared": "3 of 4",
    }


def test_no_snapshot_means_no_facts():
    assert market_facts(market(1, latest_rows=())) == {}


FACTS = {
    "total_market_cap": "$1.57T",
    "data_through": "Dec 14",
    "breadth": {"up": 1, "down": 2},
    "biggest_losses": [{"coin": "Monero (XMR)", "change": "\u221212.0%"}],
}


@pytest.mark.parametrize(
    "text",
    [
        "Total market cap stood at $1.57T on Dec 14.",
        "Monero fell -12.0%, the biggest loss; 24h volume was light and 24-hour moves mixed.",
        "Monero dropped −12.0% while two coins fell and one rose.",
        "Only 1 coin rose and 2 fell.",
        "Monero fell 12.0%.",  # direction said in words, sign left off
    ],
)
def test_quoted_figures_pass_the_check(text):
    assert check_overview(text, FACTS) is None


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("Market cap was 1.57 trillion.", "figures not on the page: 1.57"),
        ("Market cap was $1.6T.", "figures not on the page: $1.6T"),
        ("Market cap was $1.57Tn.", "figures not on the page: $1.57Tn"),
        ("Monero fell 12% in 3 days.", "figures not on the page: 12%, 3"),
        ("   ", "the overview is empty"),
    ],
)
def test_figures_not_in_the_facts_are_rejected(text, reason):
    assert check_overview(text, FACTS) == reason


class FakeViews:
    def __init__(self):
        self.view = market(1)

    async def market(self, days):
        return self.view.model_copy(update={"window_days": days})


class FakeProvider:
    def __init__(self, text="Total market cap stood at $1.57T on Dec 14.", error=None, delay=0):
        self.text = text
        self.error = error
        self.delay = delay
        self.calls = []

    def model_id(self, profile):
        return "claude-sonnet-5-5"

    async def generate(self, **kwargs):
        self.calls.append(kwargs)
        await asyncio.sleep(self.delay)
        if self.error:
            raise self.error
        return LlmGeneration(
            output=OverviewDecision(overview=self.text),
            usage=LlmUsage(input_tokens=900, output_tokens=80),
        )


def overviews(tmp_path, provider, views=None):
    return MarketOverviews(views or FakeViews(), lambda: provider, "claude-sonnet-5-5", tmp_path)


def test_reading_never_builds_the_provider(tmp_path):
    def no_provider():
        raise AssertionError("read must not need an API key")

    service = MarketOverviews(FakeViews(), no_provider, "claude-sonnet-5-5", tmp_path)
    result = asyncio.run(service.read(1))

    assert result.status == "not_written"
    assert result.facts["total_market_cap"] == "$1.57T"


def test_an_overview_is_written_once_per_set_of_facts(tmp_path):
    provider = FakeProvider()
    views = FakeViews()
    service = overviews(tmp_path, provider, views)

    first = asyncio.run(service.write(1))
    again = asyncio.run(service.write(1))
    read = asyncio.run(service.read(1))

    assert first.status == again.status == read.status == "ready"
    assert read.text == "Total market cap stood at $1.57T on Dec 14."
    assert len(provider.calls) == 1
    call = provider.calls[0]
    assert call["profile"] == "fast" and call["stage"] == "overview"
    # The model sees the formatted facts, never rows or SQL.
    assert json.loads(call["prompt"].removeprefix("Facts:\n")) == first.facts
    saved = list(tmp_path.glob("market-1d-*.json"))
    assert len(saved) == 1 and json.loads(saved[0].read_text())["input_tokens"] == 900

    # New data changes a figure, so it is a new overview.
    views.view = market(1, latest_rows=LATEST_ROWS[:3])
    assert asyncio.run(service.read(1)).status == "not_written"


def test_two_page_loads_at_once_pay_for_one_overview(tmp_path):
    provider = FakeProvider(delay=0.01)
    service = overviews(tmp_path, provider)

    async def both():
        return await asyncio.gather(service.write(1), service.write(1))

    results = asyncio.run(both())

    assert [r.status for r in results] == ["ready", "ready"]
    assert len(provider.calls) == 1


def test_a_rejected_overview_is_saved_hidden_and_retried_only_on_request(tmp_path):
    provider = FakeProvider(text="Market cap hit $9.99T.")
    service = overviews(tmp_path, provider)

    rejected = asyncio.run(service.write(1))
    reused = asyncio.run(service.write(1))

    assert rejected.status == reused.status == "rejected"
    assert rejected.reason == "figures not on the page: $9.99T"
    assert rejected.text is None and reused.text is None  # never sent to the page
    assert len(provider.calls) == 1
    saved = next(tmp_path.glob("market-1d-*.json"))
    assert json.loads(saved.read_text())["text"] == "Market cap hit $9.99T."

    provider.text = "Total market cap stood at $1.57T."
    retried = asyncio.run(service.write(1, retry=True))
    assert retried.status == "ready" and len(provider.calls) == 2


def test_a_provider_failure_is_not_saved(tmp_path):
    provider = FakeProvider(error=ProviderError("Claude overview request failed: boom"))
    service = overviews(tmp_path, provider)

    with pytest.raises(ProviderError):
        asyncio.run(service.write(1))

    assert not list(tmp_path.glob("*.json"))


async def request(app, method, path):
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://127.0.0.1:8010"
    ) as client:
        return await client.request(method, path)


def test_overview_endpoints_read_and_write(tmp_path):
    provider = FakeProvider()
    app = create_app(object(), views=object(), health_views=object(),
                     overviews=overviews(tmp_path, provider))

    before = asyncio.run(request(app, "GET", "/v1/views/overview?window=14"))
    written = asyncio.run(request(app, "POST", "/v1/views/overview?window=14"))
    bad = asyncio.run(request(app, "GET", "/v1/views/overview?window=3"))

    assert before.status_code == 200 and before.json()["status"] == "not_written"
    assert written.status_code == 200 and written.json()["status"] == "ready"
    assert written.json()["window_days"] == 14
    assert len(provider.calls) == 1
    assert bad.status_code == 422


def test_a_model_failure_is_a_503_that_names_the_model(tmp_path):
    provider = FakeProvider(error=ProviderError("Claude overview request failed: boom"))
    app = create_app(object(), views=object(), health_views=object(),
                     overviews=overviews(tmp_path, provider))

    response = asyncio.run(request(app, "POST", "/v1/views/overview?window=1"))

    assert response.status_code == 503
    assert response.json()["detail"] == "The model call failed. Try again later."


def test_a_model_outage_503_says_what_to_fix(tmp_path):
    outage = ServiceFailure(service="model", message="The key was rejected.", retryable=False)
    provider = FakeProvider(
        error=ProviderError("Claude overview request failed: 401 {...}", outage=outage)
    )
    app = create_app(object(), views=object(), health_views=object(),
                     overviews=overviews(tmp_path, provider))

    response = asyncio.run(request(app, "POST", "/v1/views/overview?window=1"))

    assert response.status_code == 503
    assert response.json()["detail"] == "The key was rejected."


def test_the_rank_move_period_can_be_quoted_in_any_window():
    # I48: a 1-day overview that said "over the last 14 days" was thrown away.
    facts = market_facts(market(1))
    assert check_overview("Ethereum climbed 2 places over the last 14 days.", facts) is None
    assert check_overview("Ethereum climbed 2 places over the last 30 days.", facts) is not None

"""A short model-written overview above the Market page (D061).

The model never sees rows or SQL. `market_facts` boils one MarketView down to a few
facts, already rounded and formatted the way the page shows them ("$2.41T", "+3.2%").
The model may only quote those strings, and `check_overview` confirms that every figure
in its text is one of them, so a figure the page doesn't show can't appear.

Each overview is written at most once per set of facts: the cache key is a hash of the
facts plus the prompt version and the model, so any data change that changes a figure
gets a new overview, and anything else reuses the saved one. A rejected overview is
saved too, and written again only on request. Nothing is written until the reader asks (D068).
"""

import asyncio
import hashlib
import json
import logging
import os
import re
from collections.abc import Callable
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from ai_agent.agent_service.contracts import AgentModel
from ai_agent.agent_service.provider import StructuredLlm
from ai_agent.agent_service.views import (
    MarketView,
    MarketViews,
    ViewTable,
    validate_window,
)

OVERVIEW_PROMPT_VERSION = "market-overview-v1"
OVERVIEW_PROFILE = "fast"
DEFAULT_OVERVIEW_DIR = Path("ai_agent/runtime/overviews")
TOP_MOVERS = 3
logger = logging.getLogger(__name__)

OVERVIEW_SYSTEM = (
    "You write the short overview at the top of a crypto market dashboard. The user sees "
    "the charts and tables right below it, so point out what stands out rather than "
    "restating everything.\n"
    "Use only the facts in the JSON you are given. Quote every figure exactly as it is "
    "written there, with the same rounding, sign and unit (write \"$2.41T\", never "
    "\"2.41 trillion\"). Do not compute anything new: no sums, differences, ratios or "
    "averages, and no numerals that are not in the facts (say \"three\", not \"3\", for "
    "a count you make yourself). Write dates as the facts write them.\n"
    "Two to four plain sentences, no lists or markdown, no predictions and no advice."
)


class OverviewDecision(AgentModel):
    """The model's whole output."""

    overview: str


class MarketOverview(BaseModel):
    """What the page shows for one window; also the saved file's shape."""

    model_config = ConfigDict(frozen=True)

    status: Literal["ready", "rejected", "not_written"]
    window_days: int
    anchor_date: str | None
    text: str | None = None
    # Why a written overview was not shown (status "rejected").
    reason: str | None = None
    facts_key: str
    model_id: str | None = None
    prompt_version: str = OVERVIEW_PROMPT_VERSION
    written_at: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    facts: dict[str, Any] = Field(default_factory=dict)

    def public(self) -> "MarketOverview":
        """What the API returns: a rejected text stays in the saved file only."""
        return self.model_copy(update={"text": None}) if self.status == "rejected" else self


# Formats -----------------------------------------------------------------------------
# These mirror ui/format.js so the overview quotes figures the way the page shows them,
# minus sign included (the check accepts a plain hyphen too).
MINUS = "\u2212"


def money(value: float | None) -> str:
    if value is None:
        return "n/a"
    sign = MINUS if value < 0 else ""
    amount = abs(value)
    if amount >= 1e12:
        return f"{sign}${amount / 1e12:.2f}T"
    if amount >= 1e9:
        return f"{sign}${amount / 1e9:.1f}B"
    if amount >= 1e6:
        return f"{sign}${amount / 1e6:.1f}M"
    if amount >= 1000:
        return f"{sign}${round(amount):,}"
    if amount >= 1:
        return f"{sign}${amount:.2f}"
    return f"{sign}${amount:.4g}"


def pct(value: float | None) -> str:
    if value is None:
        return "n/a"
    shown = f"{abs(value):.{2 if abs(value) < 10 else 1}f}"
    sign = "" if float(shown) == 0 else "+" if value > 0 else MINUS
    return f"{sign}{shown}%"


def short_date(iso: str) -> str:
    day = date.fromisoformat(iso)
    return f"{day.strftime('%b')} {day.day}"


# Facts -------------------------------------------------------------------------------


def _records(table: ViewTable | None) -> list[dict[str, Any]]:
    if table is None:
        return []
    return [dict(zip(table.columns, row, strict=True)) for row in table.rows]


def _number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _coin(row: dict[str, Any]) -> str:
    name, symbol = row.get("name"), row.get("symbol")
    return name if not symbol or name == symbol else f"{name} ({symbol})"


def market_facts(view: MarketView) -> dict[str, Any]:
    """The only input the model gets: the page's own figures, formatted as shown."""
    latest = _records(view.latest)
    if not latest or view.anchor_date is None:
        return {}
    days = view.window_days
    facts: dict[str, Any] = {
        "window": "latest day" if days == 1 else f"last {days} days",
        "data_through": short_date(view.anchor_date),
        "coins": len(latest),
    }
    caps = [_number(r.get("market_cap_usd")) for r in latest]
    if all(c is not None for c in caps):
        facts["total_market_cap"] = money(sum(caps))
    volumes = [v for v in (_number(r.get("volume_usd_24hr")) for r in latest) if v is not None]
    if volumes:
        facts["total_24h_volume"] = money(sum(volumes))

    # Price moves: the day's change for one day, otherwise first available price to latest.
    if days == 1:
        moves = [
            {"coin": _coin(r), "change": _number(r.get("price_change_pct"))} for r in latest
        ]
    else:
        moves = [
            {"coin": _coin(r), "change": _number(r.get("change_pct")),
             "since": short_date(str(r["first_date"]))}
            for r in _records(view.change)
            # One observation in the window is not evidence of a flat price.
            if r.get("first_date") != r.get("last_date")
        ]
    moves = [m for m in moves if m["change"] is not None]
    moves.sort(key=lambda m: m["change"], reverse=True)
    facts["breadth"] = {
        "up": sum(m["change"] > 0 for m in moves),
        "down": sum(m["change"] < 0 for m in moves),
        "flat": sum(m["change"] == 0 for m in moves),
        "no_comparable_price": len(latest) - len(moves),
    }

    def shown(m: dict[str, Any]) -> dict[str, Any]:
        return {**m, "change": pct(m["change"])}

    facts["biggest_gains"] = [shown(m) for m in moves[:TOP_MOVERS] if m["change"] > 0]
    facts["biggest_losses"] = [
        shown(m) for m in reversed(moves[-TOP_MOVERS:]) if m["change"] < 0
    ]

    if days > 1:
        trend = _records(view.market_trend)
        facts["days_with_data"] = f"{len(trend)} of {days}"
        # Same rule as the page's market-cap tile (capChange in ui/market-data.js): from the
        # first day with data, counting only the coins that reported on that day (D068).
        first = next((r for r in trend if (_number(r.get("market_cap_usd")) or 0) > 0), None)
        same_coins = _number(first.get("same_coins_latest_cap_usd")) if first else None
        if (
            same_coins is not None
            and "total_market_cap" in facts
            and str(first["snapshot_date"]) != view.anchor_date
        ):
            facts["market_cap_change"] = {
                "since": short_date(str(first["snapshot_date"])),
                "change": pct((same_coins / _number(first["market_cap_usd"]) - 1) * 100),
                "coins_compared": f"{first['coins']} of {len(latest)}",
            }

    # Market-cap rank moves over 14 days; positive means the coin climbed the table.
    ranked = [
        (r, int(_number(r.get("mc_rank_diff_14d"))))
        for r in latest if _number(r.get("mc_rank_diff_14d"))
    ]
    ranked.sort(key=lambda pair: pair[1], reverse=True)
    climbs = [{"coin": _coin(r), "places": d} for r, d in ranked[:2] if d > 0]
    falls = [{"coin": _coin(r), "places": -d} for r, d in reversed(ranked[-2:]) if d < 0]
    if climbs or falls:
        # The period is a value, not part of the key: the check reads only values, so
        # "over the last 14 days" would otherwise count as an invented figure (I48).
        facts["rank_moves"] = {"period": "last 14 days", "climbed": climbs, "fell": falls}
    return facts


# Check -------------------------------------------------------------------------------

# A figure: an ISO date, or a number with an optional sign, $, thousands commas,
# decimals and whatever is glued to its end (%, a unit, or letters).
_FIGURE = re.compile(r"\d{4}-\d{2}-\d{2}|[-−+]?\$?\d[\d,]*(?:\.\d+)?(?:%|[A-Za-z]+)?")
_UNITS = frozenset({"T", "B", "M", "K"})
# A fixed label that contains digits but quotes no figure.
_LABELS = re.compile(r"\b24-hour\b", re.IGNORECASE)


def _figures(text: str) -> set[str]:
    found = set()
    for token in _FIGURE.findall(_LABELS.sub(" ", text)):
        # A sign is direction, which prose may say in words ("fell 3.2%"), so it is dropped.
        token = token.lstrip("+-−").rstrip(",")
        suffix = re.search(r"[A-Za-z]+$", token)
        # A whole number glued to a word ("24h", "7th") is not a figure. Anything else with
        # an unknown suffix ("$98.1Bn") is kept, so it has to match exactly and fails.
        if suffix and suffix.group() not in _UNITS and not re.search(r"[$.]", token):
            continue
        found.add(token)
    return found


def _strings(value: Any) -> list[str]:
    if isinstance(value, dict):
        return [s for v in value.values() for s in _strings(v)]
    if isinstance(value, list):
        return [s for v in value for s in _strings(v)]
    return [str(value)]


def check_overview(text: str, facts: dict[str, Any]) -> str | None:
    """None when every figure in the text is a figure from the facts; else the reason."""
    if not text.strip():
        return "the overview is empty"
    allowed = {figure for s in _strings(facts) for figure in _figures(s)}
    unknown = sorted(_figures(text) - allowed)
    if unknown:
        return f"figures not on the page: {', '.join(unknown)}"
    return None


# Cache and writer --------------------------------------------------------------------


def facts_key(facts: dict[str, Any], model_id: str) -> str:
    payload = json.dumps(
        {"facts": facts, "prompt": OVERVIEW_PROMPT_VERSION, "model": model_id},
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


class MarketOverviews:
    """Reads saved overviews and writes a new one only when asked to."""

    def __init__(
        self,
        views: MarketViews,
        provider_factory: Callable[[], StructuredLlm],
        model_id: str,
        store_dir: Path | None = None,
    ) -> None:
        self._views = views
        # Built on the first write, so reading saved overviews never needs an API key.
        self._provider_factory = provider_factory
        self._provider: StructuredLlm | None = None
        self._model_id = model_id
        self._store = store_dir or Path(
            os.getenv("AI_AGENT_OVERVIEW_DIR", str(DEFAULT_OVERVIEW_DIR))
        )
        # Two tabs opening the page at once should pay for one overview, not two.
        self._lock = asyncio.Lock()

    def _path(self, days: int, key: str) -> Path:
        return self._store / f"market-{days}d-{key}.json"

    def _saved(self, days: int, key: str) -> MarketOverview | None:
        path = self._path(days, key)
        if not path.exists():
            return None
        return MarketOverview.model_validate_json(path.read_text(encoding="utf-8"))

    async def _current(self, days: int) -> tuple[MarketView, dict[str, Any], str]:
        days = validate_window(days)  # before it names a file
        view = await self._views.market(days)
        facts = market_facts(view)
        return view, facts, facts_key(facts, self._model_id)

    async def read(self, days: int) -> MarketOverview:
        """The saved overview for the current data, or "not_written". Never calls a model."""
        view, facts, key = await self._current(days)
        saved = self._saved(days, key)
        if saved is not None:
            return saved.public()
        return MarketOverview(
            status="not_written", window_days=days, anchor_date=view.anchor_date,
            facts_key=key, facts=facts,
        )

    async def write(self, days: int, *, retry: bool = False) -> MarketOverview:
        """Write and save the overview for the current data, unless one is saved already.

        `retry` replaces a saved rejection; a saved good overview is always reused.
        """
        view, facts, key = await self._current(days)
        async with self._lock:
            saved = self._saved(days, key)
            if saved is not None and (saved.status == "ready" or not retry):
                return saved.public()
            if not facts:
                raise ValueError("there is no snapshot data to write an overview about")
            if self._provider is None:
                self._provider = self._provider_factory()
            # A ProviderError propagates unsaved: an outage is not a verdict on this data.
            generation = await self._provider.generate(
                profile=OVERVIEW_PROFILE,
                stage="overview",
                system=OVERVIEW_SYSTEM,
                prompt="Facts:\n" + json.dumps(facts, indent=2),
                output_type=OverviewDecision,
            )
            text = generation.output.overview.strip()
            problem = check_overview(text, facts)
            usage = generation.usage
            overview = MarketOverview(
                status="rejected" if problem else "ready",
                window_days=days,
                anchor_date=view.anchor_date,
                text=text,
                reason=problem,
                facts_key=key,
                model_id=self._provider.model_id(OVERVIEW_PROFILE),
                written_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                input_tokens=usage.input_tokens if usage else None,
                output_tokens=usage.output_tokens if usage else None,
                facts=facts,
            )
            if problem:
                logger.warning("Market overview rejected (%sd, %s): %s", days, key, problem)
            self._store.mkdir(parents=True, exist_ok=True)
            self._path(days, key).write_text(overview.model_dump_json(indent=2), encoding="utf-8")
            return overview.public()

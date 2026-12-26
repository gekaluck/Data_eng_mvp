"""Render numerical answers from the final bounded rows, never from model arithmetic."""

import re
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any, Sequence

from ai_agent.agent_service.summaries import describe_row, describe_rows

TRUNCATION_NOTICE = "The result was truncated at the agent's 100-row response cap."

# A whole statement is the unit of verification. A number appearing somewhere in
# the rows (e.g. a rank of 7) says nothing about the number of unchanged ranks.
_QUANTITY = re.compile(
    r"[%$€£]|\b(?:zero|one|two|three|four|five|six|seven|eight|nine|ten|eleven|"
    r"twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|twenty|"
    r"thirty|forty|fifty|sixty|seventy|eighty|ninety|hundreds?|thousands?|millions?|"
    r"billions?|trillions?|dozens?|half|quarter|twice|double[ds]?|triple[ds]?|"
    r"first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|"
    r"none|both|neither|majority|minority|(?:no|all|every|most) (?:coins?|rows?|assets?))\b",
    re.I,
)


def has_quantity(text: str) -> bool:
    return any(c.isnumeric() for c in text) or bool(_QUANTITY.search(text))


@dataclass(frozen=True)
class Move:
    name: str
    symbol: str
    before: int | None
    after: int | None
    change: int


@dataclass(frozen=True)
class Evidence:
    summary: str
    dates: tuple[date, date] | None = None
    moves: tuple[Move, ...] = ()
    scalar: dict[str, Any] | None = None


def _integer(value: Any) -> int | None:
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return None
    # Only accept integral, bounded ranks. Avoid expanding a huge exponent to an int.
    if (
        not number.is_finite()
        or number.adjusted() > 18
        or number != number.to_integral_value()
    ):
        return None
    return int(number)


def _period(records: list[dict[str, Any]]) -> tuple[date, date] | None:
    keys = set(records[0])

    def column(*aliases: str) -> str | None:
        matches = keys.intersection(aliases)
        return next(iter(matches)) if len(matches) == 1 else None

    start = column(
        "start_date",
        "prior_date",
        "prior_date_value",
        "comparison_date",
        "comparison_snapshot_date",
        "earlier_snapshot_date",
        "prior_snapshot_date",
        "start_snapshot_date",
    )
    end = column(
        "end_date",
        "current_date",
        "current_date_value",
        "current_snapshot_date",
        "later_snapshot_date",
        "end_snapshot_date",
    )
    if not start or not end:
        return None
    pairs = {(str(row[start]), str(row[end])) for row in records}
    if len(pairs) != 1:
        return None
    try:
        first, last = map(date.fromisoformat, pairs.pop())
    except ValueError:
        return None
    return (first, last) if first < last else None


def _rank_moves(records: list[dict[str, Any]]) -> tuple[Move, ...]:
    """Accept complete rank pairs or an explicit signed movement with no rank pair."""
    keys = set(records[0])

    def column(*aliases: str) -> str | None:
        matches = keys.intersection(aliases)
        if len(matches) > 1:
            raise ValueError("ambiguous rank column")
        return next(iter(matches), None)

    name = column("name", "coin_name") or column("symbol")
    prior = column(
        "prior_rank",
        "prior_coin_rank",
        "past_coin_rank",
        "earlier_rank",
        "earlier_coin_rank",
        "start_rank",
        *(k for k in keys if re.fullmatch(r"rank_\d+_days_ago", k)),
    )
    current = column(
        "current_rank", "current_coin_rank", "later_rank", "later_coin_rank", "end_rank"
    )
    gain = column("rank_improvement", "rank_change_places", "rank_change", "gain")
    if not name or bool(prior) != bool(current) or not (prior or gain):
        return ()
    if not prior and gain == "rank_change":
        return ()  # The sign convention of a bare rank_change is ambiguous.
    moves = []
    identities = set()
    labels = set()
    for row in records:
        label = row[name]
        identity = row.get("coin_id", label)
        if (
            not isinstance(label, str)
            or not label.strip()
            or label.strip().casefold() in labels
            or not isinstance(identity, str)
            or not identity.strip()
            or identity.strip().casefold() in identities
        ):
            return ()
        before = after = None
        delta = _integer(row[gain]) if gain else None
        if prior and current:
            before, after = _integer(row[prior]), _integer(row[current])
            if before is None or after is None or min(before, after) < 1:
                return ()
            if gain and delta != before - after:
                return ()
            delta = before - after
        if delta is None:
            return ()
        for key in ("change_type", "change_category"):
            if key in row:
                direction = str(row[key]).lower().split("_")[-1]
                if direction != (
                    "rise" if delta > 0 else "fall" if delta < 0 else "unchanged"
                ):
                    return ()
        moves.append(Move(label, str(row.get("symbol") or ""), before, after, delta))
        identities.add(identity.strip().casefold())
        labels.add(label.strip().casefold())
    return tuple(moves)


def _rank_summary(ranks: tuple[Move, ...], first: date, last: date) -> str:
    moves = {r.name: r.change for r in ranks}
    parts = []
    for amount, verb in ((max(moves.values()), "rose"), (min(moves.values()), "fell")):
        if (verb == "rose" and amount <= 0) or (verb == "fell" and amount >= 0):
            continue
        names = [label for label, delta in moves.items() if delta == amount]
        subject = ", ".join(names)
        places = "place" if abs(amount) == 1 else "places"
        parts.append(f"{subject} {verb} the most ({amount:+d} {places})")
    unchanged = sum(delta == 0 for delta in moves.values())
    prefix = f"Among the {len(moves)} coins shown from {first} to {last}, "
    if not parts:
        return (
            f"All {len(moves)} coins shown kept the same rank from {first} to {last}."
        )
    summary = prefix + " and ".join(parts) + "."
    if unchanged:
        summary += f" {unchanged} kept the same rank."
    return summary


def evidence_for(
    columns: Sequence[str], rows: Sequence[Sequence[Any]], truncated: bool
) -> Evidence:
    """Keep labels attached to values. Never infer population counts from a result cap."""
    if not rows:
        return Evidence("The query returned no rows.")
    if truncated:
        return Evidence(f"Showing {len(rows)} rows from a truncated result.")
    if not columns or any(len(row) != len(columns) for row in rows):
        return Evidence("The result could not be summarized.")
    columns = tuple(key.casefold() for key in columns)
    records = [dict(zip(columns, row, strict=True)) for row in rows]
    unique = len(set(columns)) == len(columns)
    dates = _period(records) if unique else None
    if len(rows) > 1 and dates:
        try:
            ranks = _rank_moves(records)
        except ValueError:
            ranks = ()
        if ranks:
            return Evidence(_rank_summary(ranks, *dates), dates, ranks)
    if (
        len(columns) == 1
        and columns[0] in ("name", "symbol", "coin_name")
        and len(rows) <= 5
        and all(row[0] for row in rows)
    ):
        return Evidence(", ".join(str(row[0]) for row in rows) + ".")

    # A scalar result has no table in Ask. Preserve every field, including dates and nulls.
    first = describe_row(columns, rows[0])
    if len(rows) == 1:
        window = dates and "window_price_change_pct" in columns
        sentence = describe_rows(records, dates) if window else None
        return Evidence(
            sentence or first[:1].upper() + first[1:] + ".",
            dates,
            scalar=records[0] if unique else None,
        )
    if unique and (sentence := describe_rows(records, dates)):
        return Evidence(sentence, dates)
    if len(rows) <= 3 and len(columns) <= 4:
        return Evidence(". ".join(describe_row(columns, row) for row in rows) + ".", dates)
    if len(columns) <= 4:
        return Evidence(f"The first of {len(rows)} rows shows {first}.", dates)
    return Evidence(f"The table shows {len(rows)} rows.", dates)


def verified_summary(
    columns: Sequence[str], rows: Sequence[Sequence[Any]], truncated: bool
) -> str:
    return evidence_for(columns, rows, truncated).summary

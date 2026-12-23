"""Render numerical answers from the final bounded rows, never from model arithmetic."""

import re
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any, Sequence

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


def supported_answer(text: str, summary: str) -> bool:
    return text.strip() == summary or not has_quantity(text)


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


def _rank_summary(records: list[dict[str, Any]]) -> str | None:
    """Only compare distinct coins with an unambiguous pair of dates and ranks."""
    keys = set(records[0])

    def column(*aliases: str) -> str | None:
        matches = keys.intersection(aliases)
        return next(iter(matches)) if len(matches) == 1 else None

    name = column("name", "coin_name") or column("symbol")
    start = column(
        "start_date",
        "prior_date",
        "prior_date_value",
        "comparison_date",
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
    prior = column(
        "prior_rank",
        "prior_coin_rank",
        "earlier_rank",
        "earlier_coin_rank",
        "start_rank",
        *(k for k in keys if re.fullmatch(r"rank_\d+_days_ago", k)),
    )
    current = column(
        "current_rank", "current_coin_rank", "later_rank", "later_coin_rank", "end_rank"
    )
    gain = column("rank_improvement", "rank_change_places", "rank_change", "gain")
    if not (name and start and end and prior and current):
        return None
    first, last = str(records[0][start]), str(records[0][end])
    try:
        if date.fromisoformat(first) >= date.fromisoformat(last):
            return None
    except ValueError:
        return None

    moves = {}
    identities = set()
    for row in records:
        label = row[name]
        identity = row.get("coin_id", label)
        before, after = _integer(row[prior]), _integer(row[current])
        if (
            not isinstance(label, str)
            or not label.strip()
            or label in moves
            or not isinstance(identity, str)
            or not identity.strip()
            or identity in identities
            or (str(row[start]), str(row[end])) != (first, last)
            or before is None
            or after is None
            or min(before, after) < 1
        ):
            return None
        delta = before - after
        if gain and _integer(row[gain]) != delta:
            return None
        moves[label] = delta
        identities.add(identity)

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


def _field(column: str, value: Any) -> str:
    label = column.replace("_", " ")
    if value is None:
        return f"{label} unavailable"
    if column.endswith("_usd"):
        try:
            amount = Decimal(str(value))
            if amount.is_finite() and -30 <= amount.as_tuple().exponent <= 20:
                shown = f"{amount:,f}"
                return f"{label[:-4]} ${shown}"
        except InvalidOperation:
            pass
    if column.endswith("_pct") or "_pct_over_" in column:
        return f"{label.replace(' pct', '')} {value}%"
    return f"{label} {value}"


def verified_summary(
    columns: Sequence[str], rows: Sequence[Sequence[Any]], truncated: bool
) -> str:
    """Keep labels attached to values. Never infer population counts from a result cap."""
    if not rows:
        return "The query returned no rows."
    if truncated:
        return f"Showing {len(rows)} rows from a truncated result."
    if not columns or any(len(row) != len(columns) for row in rows):
        return "The result could not be summarized."
    columns = tuple(key.casefold() for key in columns)
    if len(rows) > 1 and len(set(columns)) == len(columns):
        ranks = _rank_summary([dict(zip(columns, row, strict=True)) for row in rows])
        if ranks:
            return ranks
    if (
        len(columns) == 1
        and columns[0] in ("name", "symbol", "coin_name")
        and len(rows) <= 5
        and all(row[0] for row in rows)
    ):
        return ", ".join(str(row[0]) for row in rows) + "."

    # A scalar result has no table in Ask. Preserve every field, including dates and nulls.
    def describe(row: Sequence[Any]) -> str:
        return ", ".join(
            _field(key, value) for key, value in zip(columns, row, strict=True)
        )

    first = describe(rows[0])
    if len(rows) == 1:
        return first[:1].upper() + first[1:] + "."
    if len(rows) <= 3 and len(columns) <= 4:
        return ". ".join(describe(row) for row in rows) + "."
    if len(columns) <= 4:
        return f"The first of {len(rows)} rows shows {first}."
    return f"The table shows {len(rows)} rows."

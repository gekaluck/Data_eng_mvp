"""Plain sentences for the result shapes Ask returns most often (D085).

Every figure is copied or computed from the rows. A sentence describes only the rows it was
given, and each function returns None when a name, date or value leaves room for doubt.
grounding.py then falls back to a generic sentence.
"""

import re
from collections.abc import Sequence
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

Record = dict[str, Any]

MAX_LISTED = 10
_IDENTITY = ("coin_id", "symbol", "name", "coin_name")
_LABELS = {
    "volume_usd_24hr": "24h volume",
    "vwap_24hr": "24h VWAP",
}
# The model renames columns, so read the unit from the words. Gold's prices and volumes are
# all in USD. A count, rank or change of one is not an amount of money.
_MONEY = re.compile(r"_usd$|price|volume|vwap|market_cap")
_NOT_MONEY = re.compile(
    r"pct|percent|rank|count|change|diff|ratio|share|date|days|coverage|flag"
)
_ROLLING = re.compile(
    r"(?:wkly|weekly).*roll.*avg|roll.*avg.*7_snapshot|7_snapshot.*avg"
)
_PERCENT = re.compile(r"_pct$|_pct_over_")
_RANK_GAIN = re.compile(r"(?:mc_)?rank_(?:diff|improvement|gain)_(\d+)d")


# --- numbers ---------------------------------------------------------------------------


def number(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        amount = Decimal(str(value))
    except InvalidOperation:
        return None
    return amount if amount.is_finite() and -30 <= amount.adjusted() <= 20 else None


def _rounded(amount: Decimal, places: int) -> Decimal:
    """Round to `places` decimals, or keep four significant digits of a small value."""
    if amount and abs(amount) < 1:
        places = max(places, 3 - amount.adjusted())
    if -amount.as_tuple().exponent <= places:
        return amount
    return amount.quantize(Decimal(1).scaleb(-places))


def usd(amount: Decimal) -> str:
    size = abs(amount)
    sign = "-" if amount < 0 else ""
    # Move up a unit when rounding would reach it: $999,999,999 is $1.00 billion.
    units = (
        (10**12, 10**9, "trillion"),
        (10**9, 10**6, "billion"),
        (10**6, 1, "million"),
    )
    for scale, below, word in units:
        if round(size / below, 2) * below >= scale:
            return f"{sign}${size / scale:,.2f} {word}"
    if size >= 10:
        return f"{sign}${size:,.2f}"
    # Near $1 the extra digits matter: a stablecoin at $1.0002 is not at $1.00.
    shown = f"{_rounded(size, 4):f}"
    whole, _, cents = shown.partition(".")
    return f"{sign}${whole}.{cents.ljust(2, '0')}"


def percent(amount: Decimal, *, signed: bool = False) -> str:
    return f"{_rounded(amount, 2):{'+' if signed else ''}f}%"


# --- one row ---------------------------------------------------------------------------


def _label(column: str) -> str:
    kind = re.search(r"price|volume", column)
    if kind and _ROLLING.search(column) and not _NOT_MONEY.search(column):
        return f"7-snapshot average {'24h volume' if kind[0] == 'volume' else 'price'}"
    return _LABELS.get(column, column.replace("_", " "))


def _field(column: str, value: Any) -> str:
    label = _label(column)
    if value is None:
        return f"{label} unavailable"
    amount = number(value)
    if amount is not None and _MONEY.search(column) and not _NOT_MONEY.search(column):
        return f"{label.removesuffix(' usd')} {usd(amount)}"
    if amount is not None and _PERCENT.search(column):
        return f"{label.replace(' pct', '')} {percent(amount)}"
    if isinstance(value, float) and amount is not None:
        return f"{label} {_rounded(amount, 4):,f}"
    return f"{label} {value}"


def describe_row(columns: Sequence[str], row: Sequence[Any]) -> str:
    """Name every field. Lead with the coin and date when both are known."""
    pairs = list(zip(columns, row, strict=True))
    record = dict(pairs)
    coin = next(
        (record[k] for k in ("coin_name", "name", "symbol") if record.get(k)), None
    )
    if coin and record.get("snapshot_date") and len(record) == len(pairs):
        rest = [p for p in pairs if p[0] not in (*_IDENTITY, "snapshot_date")]
        if rest:
            return f"{coin} on {record['snapshot_date']}: " + ", ".join(
                _field(*p) for p in rest
            )
    return ", ".join(_field(*pair) for pair in pairs)


# --- several rows ----------------------------------------------------------------------


def describe_rows(records: list[Record], dates: tuple[date, date] | None) -> str | None:
    """Return the first sentence that fits the columns, or None."""
    if dates and "window_price_change_pct" in records[0]:
        return _window_changes(records, *dates)
    return (
        _daily_prices(records)
        or _market_cap_ranks(records)
        or _rank_changes(records)
        or _one_day_moves(records)
        or _stablecoin_share(records)
    )


def _join(items: list[str]) -> str:
    return items[0] if len(items) == 1 else f"{', '.join(items[:-1])} and {items[-1]}"


def _names(records: list[Record]) -> list[str] | None:
    key = next((k for k in ("coin_name", "name", "symbol") if k in records[0]), None)
    names = [row[key] for row in records] if key else []
    if not names or not all(isinstance(n, str) and n.strip() for n in names):
        return None
    return names if len({n.casefold() for n in names}) == len(names) else None


def _single_date(records: list[Record]) -> date | None:
    values = {str(row.get("snapshot_date")) for row in records}
    try:
        return date.fromisoformat(values.pop()) if len(values) == 1 else None
    except ValueError:
        return None


def _whole(value: Any) -> int | None:
    amount = number(value)
    return (
        int(amount)
        if amount is not None and amount == amount.to_integral_value()
        else None
    )


def _window_changes(records: list[Record], first: date, last: date) -> str | None:
    """Compare endpoint returns for a shared period, never the whole market."""
    required = {"start_price_usd", "end_price_usd", "window_price_change_pct"}
    if not required <= records[0].keys() or not (names := _names(records)):
        return None
    changes = []
    for row in records:
        start, end = number(row["start_price_usd"]), number(row["end_price_usd"])
        change = number(row["window_price_change_pct"])
        if start is None or end is None or start <= 0 or end <= 0 or change is None:
            return None
        calculated = (end - start) * 100 / start
        if calculated * change <= 0 or abs(calculated - change) > Decimal("1e-6"):
            return None
        if "observed_days" in row:
            days = _whole(row["observed_days"])
            if days is None or not 2 <= days <= (last - first).days + 1:
                return None
        changes.append(change)

    if len(names) == 1:
        row, change = records[0], changes[0]
        return (
            f"{names[0]} {'rose' if change > 0 else 'fell'} "
            f"from {usd(number(row['start_price_usd']))} on {first} "
            f"to {usd(number(row['end_price_usd']))} on {last} "
            f"({percent(change, signed=True)})."
        )
    period = f"From {first} to {last}"
    best, worst = max(changes), min(changes)
    if worst < 0 < best:
        up, down = names[changes.index(best)], names[changes.index(worst)]
        if len(names) == 2:
            return f"{period}, {up} rose {percent(best)} and {down} fell {percent(-worst)}."
        if changes.count(best) > 1 or changes.count(worst) > 1:
            return None
        return (
            f"{period}, {up} had the largest gain ({percent(best, signed=True)}) "
            f"and {down} the largest drop ({percent(worst, signed=True)})."
        )
    if best < 0:
        verb, noun = "fell", "drop"
    else:
        verb, noun = "rose", "gain"
    largest, smallest = max(changes, key=abs), min(changes, key=abs)
    if changes.count(largest) > 1 or changes.count(smallest) > 1:
        return None
    subject = "both coins" if len(names) == 2 else f"all {len(names)} coins"
    return (
        f"{period}, {subject} shown {verb}. "
        f"{names[changes.index(largest)]} had the largest {noun} ({percent(largest, signed=True)}) "
        f"and {names[changes.index(smallest)]} the smallest ({percent(smallest, signed=True)})."
    )


def _daily_prices(records: list[Record]) -> str | None:
    """One coin's price on several dates, with the daily change where it was returned."""
    allowed = {
        *_IDENTITY,
        "snapshot_date",
        "price_usd",
        "prev_price_usd",
        "price_change_pct",
    }
    if not {"snapshot_date", "price_usd"} <= set(records[0]) <= allowed:
        return None
    # The same coin on every row, and each date once.
    if any(
        len({row[key] for row in records}) != 1
        for key in _IDENTITY
        if key in records[0]
    ):
        return None
    try:
        days = {date.fromisoformat(str(row["snapshot_date"])): row for row in records}
    except ValueError:
        return None
    if len(days) != len(records):
        return None
    prices: dict[date, Decimal] = {}
    changes: dict[date, Decimal] = {}
    for day in sorted(days):
        row = days[day]
        price, before = number(row["price_usd"]), number(row.get("prev_price_usd"))
        change = number(row.get("price_change_pct"))
        if price is None or price <= 0:
            return None
        # Two coins can hide behind unique dates. Their prices won't agree with each other.
        yesterday = prices.get(day - timedelta(days=1))
        if before is not None:
            if before <= 0 or (yesterday is not None and before != yesterday):
                return None
            if change is not None and abs(
                (price - before) * 100 / before - change
            ) > Decimal("1e-6"):
                return None
        prices[day] = price
        if change is not None:
            changes[day] = change

    first, last = min(prices), max(prices)
    # Days picked for their moves, such as the five sharpest drops, are not a price trend.
    # Gold leaves the change empty after a gap, so a real series with gaps lacks one somewhere.
    gaps = (last - first).days + 1 != len(prices)
    one_way = all(c < 0 for c in changes.values()) or all(
        c > 0 for c in changes.values()
    )
    if len(prices) > 2 and gaps and len(changes) == len(prices) and one_way:
        return None
    total = (prices[last] - prices[first]) * 100 / prices[first]
    coin = next(
        (records[0][k] for k in ("coin_name", "name", "symbol") if records[0].get(k)),
        "The price",
    )
    ends = f"{usd(prices[first])} on {first} to {usd(prices[last])} on {last}"
    verb = "rose" if total > 0 else "fell"
    text = (
        f"{coin} {verb} from {ends} ({percent(total, signed=True)})."
        if total
        else f"{coin} was {usd(prices[first])} on both {first} and {last}."
    )
    if not changes:
        high, low = max(prices, key=prices.get), min(prices, key=prices.get)
        if prices[high] == prices[low]:
            return text
        # A query may return only some dates, often just the two ends of a period.
        if len(prices) == 2:
            return text
        every_day = (last - first).days + 1 == len(prices)
        opening = "The" if every_day else f"Of the {len(prices)} dates shown, the"
        return (
            f"{text} {opening} highest was {usd(prices[high])} on {high} "
            f"and the lowest was {usd(prices[low])} on {low}."
        )
    return text + _daily_moves(changes, len(prices))


def _stablecoin_share(records: list[Record]) -> str | None:
    """Stablecoins' part of the tracked market cap on several dates (D094)."""
    if set(records[0]) != {"snapshot_date", "stablecoin_share_pct"}:
        return None
    shares: dict[date, Decimal] = {}
    for row in records:
        try:
            day = date.fromisoformat(str(row["snapshot_date"]))
        except ValueError:
            return None
        share = number(row["stablecoin_share_pct"])
        if day in shares or share is None or not 0 <= share <= 100:
            return None
        shares[day] = share
    first, last = min(shares), max(shares)
    whole = "of the tracked coins' market cap"
    if shares[first] == shares[last]:
        text = f"Stablecoins were {percent(shares[first])} {whole} on both {first} and {last}."
    else:
        text = (
            f"Stablecoins went from {percent(shares[first])} {whole} on {first} "
            f"to {percent(shares[last])} on {last}."
        )
    high, low = max(shares, key=shares.get), min(shares, key=shares.get)
    if len(shares) > 2 and shares[high] != shares[low]:
        text += (
            f" The highest was {percent(shares[high])} on {high} "
            f"and the lowest was {percent(shares[low])} on {low}."
        )
    return f"{text} Coins entering or leaving the tracked list also move this share."


def _daily_moves(changes: dict[date, Decimal], dates: int) -> str:
    up = [day for day in changes if changes[day] > 0]
    down = [day for day in changes if changes[day] < 0]
    counts = [
        f"{verb} on {len(days)}"
        for verb, days in (("rose", up), ("fell", down))
        if days
    ]
    if not counts:
        return " No daily change was recorded."
    head, *rest = counts
    size = len(up or down)
    counts = [f"{head} {'day' if size == 1 else 'days'}", *rest]
    extremes = [
        f"{percent(changes[day], signed=True)} on {day}"
        for day in (
            max(up, key=changes.get, default=None),
            min(down, key=changes.get, default=None),
        )
        if day
    ]
    noun = "move was" if len(extremes) == 1 else "moves were"
    text = f" It {_join(counts)}. The largest daily {noun} {_join(extremes)}."
    if missing := dates - len(changes):
        text += f" Daily change is missing for {missing} of the {dates} dates."
    return text


def _one_day_moves(records: list[Record]) -> str | None:
    """Gains or drops picked from several coins or dates. Name the largest and its date."""
    name = next((k for k in ("coin_name", "name", "symbol") if k in records[0]), None)
    needed = {"snapshot_date", "prev_price_usd", "price_usd", "price_change_pct"}
    if not name or not needed <= records[0].keys():
        return None
    moves = []
    for row in records:
        before, after = number(row["prev_price_usd"]), number(row["price_usd"])
        change = number(row["price_change_pct"])
        if not row[name] or not before or before < 0 or after is None or change is None:
            return None
        if abs((after - before) * 100 / before - change) > Decimal("1e-6"):
            return None
        try:
            day = date.fromisoformat(str(row["snapshot_date"]))
        except ValueError:
            return None
        moves.append((abs(change), change, row[name], day))
    if not (all(m[1] < 0 for m in moves) or all(m[1] > 0 for m in moves)):
        return None
    size, change, coin, day = max(moves, key=lambda m: m[0])
    if sum(m[0] == size for m in moves) > 1:
        return None
    text = (
        f"The largest one-day {'drop' if change < 0 else 'gain'} shown was {coin}'s, "
        f"{percent(change, signed=True)} on {day}."
    )
    if all(m[3] == day for m in moves):
        count = "Both" if len(moves) == 2 else f"All {len(moves)}"
        text += f" {count} were on that date."
    return text


def _market_cap_ranks(records: list[Record]) -> str | None:
    """Coins listed by rank on one date, each with its market cap."""
    rank = next(
        (k for k in ("coin_rank", "mc_rank", "market_cap_rank") if k in records[0]),
        None,
    )
    if not rank or "market_cap_usd" not in records[0] or len(records) > MAX_LISTED:
        return None
    if any(_RANK_GAIN.fullmatch(key) or "change" in key for key in records[0]):
        return None  # The question was probably about a move.
    names, day = _names(records), _single_date(records)
    ranks = [_whole(row[rank]) for row in records]
    caps = [number(row["market_cap_usd"]) for row in records]
    if not names or not day or None in ranks or None in caps:
        return None
    # Another order suggests another question.
    if min(ranks) < 1 or ranks != sorted(set(ranks)):
        return None
    listed = [
        f"#{r} {n} ({usd(c)})" for r, n, c in zip(ranks, names, caps, strict=True)
    ]
    return f"Market cap ranks on {day}: {_join(listed)}."


def _rank_changes(records: list[Record]) -> str | None:
    """Coins on one date with their rank change over a stated number of days.

    Only names that fix the sign are read: positive means the coin moved up the table.
    """
    gains = [key for key in records[0] if _RANK_GAIN.fullmatch(key)]
    current = [
        key
        for key in (
            "current_mc_rank",
            "current_rank",
            "current_coin_rank",
            "mc_rank",
            "coin_rank",
        )
        if key in records[0]
    ]
    if len(gains) != 1 or len(current) != 1 or len(records) > MAX_LISTED:
        return None
    names, day = _names(records), _single_date(records)
    ranks = [_whole(row[current[0]]) for row in records]
    moves = [_whole(row[gains[0]]) for row in records]
    if not names or not day or None in ranks or None in moves or min(ranks) < 1:
        return None
    parts, unchanged = [], 0
    for name, rank, move in zip(names, ranks, moves, strict=True):
        if rank + move < 1:
            return None  # No coin can have come from a rank above the first.
        if move == 0:
            unchanged += 1
            continue
        places = "place" if abs(move) == 1 else "places"
        parts.append(
            f"{name} {'rose' if move > 0 else 'fell'} to rank {rank} ({move:+d} {places})"
        )
    days = _RANK_GAIN.fullmatch(gains[0])[1]
    since = f"Compared with {days} days before {day}"
    if not parts:
        return f"{since}, all {len(records)} coins shown kept the same rank."
    kept = (
        f" {unchanged} of the {len(records)} coins shown kept the same rank."
        if unchanged
        else ""
    )
    return f"{since}, {_join(parts)}.{kept}"

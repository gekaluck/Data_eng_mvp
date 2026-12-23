"""Conservative English paraphrases. Match whole claims to identified facts."""

import re
from decimal import Decimal, DecimalException

from sqlglot import exp, parse_one
from sqlglot.errors import SqlglotError

from ai_agent.agent_service.grounding import Evidence, Move, has_quantity


def _normal(text: str) -> str:
    return " ".join(
        text.casefold().replace("−", "-").replace("’", "'").split()
    ).removesuffix(".")


def _query(sql: str | None) -> exp.Select | None:
    if sql:
        try:
            tree = parse_one(sql, read="trino")
            if isinstance(tree, exp.Select):
                return tree
        except (SqlglotError, RecursionError):
            pass
    return None


def _absolute_limit(sql: str | None, moves: tuple[Move, ...]) -> bool:
    """Check the explicit top-N claim, including the sort, against the executed query."""
    tree = _query(sql)
    if tree is None or tree.args.get("offset"):
        return False
    limit, order = tree.args.get("limit"), tree.args.get("order")
    if (
        not limit
        or not order
        or not order.expressions
        or str(limit.expression) != str(len(moves))
    ):
        return False
    key = order.expressions[0]
    if not key.args.get("desc") or not isinstance(key.this, exp.Abs):
        return False
    diff = key.this.this
    if (
        not isinstance(diff, exp.Sub)
        or diff.left == diff.right
        or not all(
            isinstance(c, exp.Column) and c.name.lower() == "coin_rank"
            for c in (diff.left, diff.right)
        )
    ):
        return False
    values = [abs(m.change) for m in moves]
    return values == sorted(values, reverse=True)


def supported_caveat(text: str, facts: Evidence, sql: str | None) -> bool:
    if not has_quantity(text):
        return True
    if not facts.dates:
        return False
    first, last = facts.dates
    days = (last - first).days
    rest = _normal(text)
    # Consume only phrases justified by this pair. Another figure in the same
    # caveat must still pass validation.
    rest = re.sub(
        r"\b(?:one of the two|both|two) (?:(?:comparison|snapshot|exact) )?dates\b",
        "dates",
        rest,
    )
    rest = rest.replace("both the prior and latest dates", "dates").replace(
        "those two days", "those dates"
    )
    rest = rest.replace(
        "dates being present, and they were both found", "dates being present"
    )
    rest = re.sub(
        rf"\b{days} (?:calendar )?days (?:apart|before the latest (?:available date|snapshot))\b",
        "interval",
        rest,
    )
    if _prices(facts):
        rest = re.sub(
            r"\btwo (?:daily )?(?:snapshot prices|price_usd values)\b", "prices", rest
        )
    phrase = f"only the top {len(facts.moves)} movers by absolute rank change are shown"
    if (
        facts.moves
        and (rest == phrase or rest.startswith(phrase + ", "))
        and _absolute_limit(sql, facts.moves)
    ):
        rest = rest[len(phrase) :]
    if facts.moves and rest.endswith(", so both are included"):
        return _tie(
            rest.removesuffix(", so both are included"),
            _aliases(facts.moves),
            facts.moves,
        )
    return not has_quantity(rest)


_SMALL = "zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen twenty".split()


def _count(n: int) -> str:
    return rf"(?:{n}|{_SMALL[n]})" if 0 <= n < len(_SMALL) else str(n)


def _unchanged(text: str, unchanged: int, total: int) -> bool:
    return bool(
        re.fullmatch(
            rf"(?:(?:of (?:the )?{_count(total)} coins(?: shown| compared)?, )?{_count(unchanged)}(?: coins)?"
            rf"|{_count(unchanged)} of (?:the )?{_count(total)} coins)"
            r" (?:were unchanged|held their ranks?|kept the same rank|"
            r"stayed put|did not change rank|remained unchanged)",
            text,
        )
    )


def _aliases(moves: tuple[Move, ...]) -> dict[str, Move | None]:
    aliases: dict[str, Move | None] = {}
    for move in moves:
        name, symbol = move.name.casefold(), move.symbol.casefold()
        names = {name}
        if symbol:
            names.update(
                (symbol, f"{name} ({symbol})", name.removesuffix(" " + symbol))
            )
        for label in names:
            aliases[label] = move if aliases.get(label, move) == move else None
    return aliases


def _movement(clause: str, move: Move, moves: tuple[Move, ...]) -> bool:
    """Direction, extreme, endpoints and signed amount must all describe this coin."""
    n = move.change
    if not n:
        return False
    rise = n > 0
    verb = (
        "(?:rose|moved up|climbed|gained)"
        if rise
        else "(?:fell|moved down|dropped|lost)"
    )
    direction = "up" if rise else "down"
    gerund = "gaining" if rise else "dropping"
    signed = re.escape(f"{n:+d}")
    amount = _count(abs(n))
    places = rf"{amount} (?:places?|spots?|positions?)"
    extreme = (max if rise else min)(m.change for m in moves)
    if "the most" in clause and (
        n != extreme or sum(m.change == n for m in moves) != 1
    ):
        return False
    head = rf"{verb}(?: the most)?(?: in market cap rank)?"
    if re.fullmatch(
        rf"{head}(?:, (?:{direction}|{gerund})| by)? {places}(?: in market cap rank)?(?: \((?:change of )?{signed}\))?",
        clause,
    ):
        return True
    if re.fullmatch(rf"{head} \({signed}(?: places?)?\)", clause):
        return True
    if move.before is None or move.after is None:
        return False
    pair = rf"(?:rank )?{move.before} to (?:rank )?{move.after}"
    detail = rf" \((?:{signed}(?: places?)?|{direction} {amount})\)"
    return bool(
        re.fullmatch(
            rf"(?:{head}(?: {places})?,?(?: moving)? from {pair}(?:{detail})?|{head}, {direction} {places} \({pair}\))",
            clause,
        )
    )


def _tie(text: str, aliases: dict[str, Move | None], moves: tuple[Move, ...]) -> bool:
    """Require the entire tied group. Check each optional rank pair against its own coin."""
    for direction, verb, extreme in (("up", "rise", max), ("down", "fall", min)):
        n = extreme(m.change for m in moves)
        expected = {m for m in moves if m.change == n}
        if len(expected) != 2 or n == 0 or (verb == "rise") != (n > 0):
            continue
        tie = rf"tie(?:d)? for the (?:largest|biggest) {verb}"
        match = re.fullmatch(
            rf"(?:two|2) coins {tie} at {re.escape(f'{n:+d}')} places each: (.+)", text
        )
        if not match:
            match = re.fullmatch(
                rf"(.+) {tie}(?:, each {direction} {abs(n)} places)?", text
            )
        if not match:
            continue
        for member in match[1].split(" and "):
            name, _, pair = member.partition(" (rank ")
            move = aliases.get(name)
            if not move or move not in expected:
                return False
            if pair and (
                move.before is None
                or pair
                not in (
                    f"{move.before} to {move.after})",
                    f"{move.before} to {move.after}, {n:+d})",
                )
            ):
                return False
            expected.remove(move)
        return not expected
    return False


def _rank_claim(
    text: str, moves: tuple[Move, ...], aliases: dict[str, Move | None]
) -> bool:
    if "tied for" in text or "tie for" in text:
        return _tie(text, aliases, moves)
    if _unchanged(text, sum(m.change == 0 for m in moves), len(moves)):
        return True
    if re.fullmatch(
        r"only coins (?:present|ranked) on both (?:snapshot )?dates were compared(?:, and there were no ties)?",
        text,
    ):
        return "no ties" not in text or len({m.change for m in moves}) == len(moves)
    if text.count(", followed by ") > 1:
        return False
    if ", followed by " in text:
        lead, _, other = text.partition(", followed by ")
        following = other.replace(", from ", " fell from ", 1)
        falls = sorted(m.change for m in moves if m.change < 0)
        name = other.partition(", from ")[0]
        follower = aliases.get(name)
        return bool(
            "fell the most" in lead
            and follower
            and len(falls) >= 2
            and follower.change == falls[1]
            and _rank_claim(lead, moves, aliases)
            and _rank_claim(following, moves, aliases)
        )
    if ", while " in text:
        return all(_rank_claim(part, moves, aliases) for part in text.split(", while "))
    # A conjunction can join names or separate movements.
    verbs = r"(?:rose|fell|moved|climbed|gained|dropped|lost|were|held)"
    if " and " in text and re.search(rf" {verbs} ", text.partition(" and ")[0]):
        return all(_rank_claim(part, moves, aliases) for part in text.split(" and "))
    match = re.fullmatch(
        rf"(.+?) (?:each )?({verbs} .+)",
        text,
    )
    if not match:
        return False
    group = [aliases.get(s) for s in re.split(r", (?:and )?| and ", match[1])]
    if None in group or len(group) != len(set(group)):
        return False
    if match[2] in ("were unchanged", "held their ranks"):
        return all(m.change == 0 for m in group)
    return all(_movement(match[2], m, moves) for m in group)


def _rank_clauses(text: str, facts: Evidence) -> list[str]:
    if not facts.dates:
        return []
    first, last = facts.dates
    days = (last - first).days
    prefix = (
        rf"(?:between {first} and {last}|from {first} to {last}|"
        rf"comparing (?:{first} with {last}|{last} with {first}(?: \({days} (?:calendar )?days earlier\))?)"
        rf"(?: \({days} (?:calendar )?days apart\))?)"
    )
    text = re.sub(
        rf"^{prefix}(?:(?:, among| for) coins present on both dates)?, ", "", text
    )
    return re.split(r"\. |; ", text)


def states_unchanged_count(text: str, facts: Evidence, count: int, total: int) -> bool:
    """Require a count statement. A number in a date or individual rank is insufficient."""
    return any(
        _unchanged(clause, count, total)
        for clause in _rank_clauses(_normal(text), facts)
    )


def _prices(facts: Evidence) -> tuple[Decimal, Decimal, Decimal] | None:
    row = facts.scalar or {}
    if not facts.dates or not {"start_price_usd", "end_price_usd"} <= row.keys():
        return None
    try:
        p, q = Decimal(str(row["start_price_usd"])), Decimal(str(row["end_price_usd"]))
        if not all(
            n.is_finite() and n > 0 and -30 <= n.adjusted() <= 30 for n in (p, q)
        ):
            return None
        pct = (q - p) * 100 / p
        for key in ("change_pct", "price_change_pct", "price_change_pct_over_period"):
            if key in row:
                value = Decimal(str(row[key]))
                if not value.is_finite() or abs(value - pct) > Decimal("1e-10"):
                    return None
        return p, q, pct
    except DecimalException:
        return None


def _price_answer(text: str, facts: Evidence, sql: str | None) -> bool:
    values = _prices(facts)
    if not values:
        return False
    p, q, pct = values
    first, last = facts.dates
    days = (last - first).days
    tree = _query(sql)
    where = tree.args.get("where") if tree else None
    if not where:
        return False
    # The entity is usually a WHERE filter rather than a projected field.
    predicates = (
        where.this.flatten() if isinstance(where.this, exp.And) else [where.this]
    )
    names = [
        condition.right.this
        for condition in predicates
        if isinstance(condition, exp.EQ)
        and isinstance(condition.left, exp.Column)
        and condition.left.name == "coin_id"
        and isinstance(condition.right, exp.Literal)
        and condition.right.is_string
    ]
    if (
        len(names) != 1
        or (
            facts.scalar.get("coin_id") is not None
            and facts.scalar["coin_id"] != names[0]
        )
        or not pct
        or abs(pct) < Decimal("0.005")
        or min(p, q) < Decimal("0.01")
    ):
        return False
    coin = re.escape(names[0].replace("-", " ").casefold())
    verb = "fell" if pct < 0 else "rose"

    def usd(n: Decimal) -> str:
        amount = re.escape(f"{n:,.2f}")
        return rf"(?:\${amount}|{amount} usd)"

    percent = re.escape(f"{abs(pct):.2f}")
    return bool(
        re.fullmatch(
            rf"{coin}(?:'s usd price)? {verb} (?:by )?(?:about )?{percent}% between "
            rf"(?:the two snapshot dates: from {usd(p)} on {first} to {usd(q)} on {last}(?: \({days} calendar days apart\))?"
            rf"|{first} \({usd(p)}\) and {last} \({usd(q)}\)(?:, which is {days} calendar days apart)?"
            rf"|{first} and {last})",
            text,
        )
    )


def supported_answer(text: str, facts: Evidence, sql: str | None) -> bool:
    if text.strip() == facts.summary or not has_quantity(text):
        return True
    if not facts.dates:
        return False
    value = _normal(text)
    if facts.moves:
        aliases = _aliases(facts.moves)
        return all(
            _rank_claim(clause, facts.moves, aliases)
            for clause in _rank_clauses(value, facts)
        )
    return _price_answer(value, facts, sql)

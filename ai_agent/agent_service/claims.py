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
    pair = rf"(?:{first} and {last}|{last} and {first})"
    rest = re.sub(
        rf"\b(?:both|two)(?: (?:compared |snapshot )?dates)? \(?{pair}\)?",
        "dates",
        rest,
    )
    rest = rest.replace(f"{first} (prior) and {last} (current)", "the endpoints")
    rest = re.sub(
        r"\b(?:on|in) (?:just |only )?one (?:of the dates|date)\b", "on a date", rest
    )
    rest = re.sub(r"coins present on both(?=\.|$)", "coins present on the dates", rest)
    rest = rest.replace(
        "the comparison covers both,", "the comparison covers the dates,"
    )
    if facts.moves:
        rest = rest.replace(
            f"the result has {len(facts.moves)} rows", "the result has rows"
        )
        rest = rest.replace(f"dates ({len(facts.moves)} rows)", "dates")
        rest = rest.replace(f"the {days}-day prior date", "the prior date")
        if "within the " in rest:
            query = _query(sql)
            limit = query.args.get("limit") if query else None
            if limit and isinstance(limit.expression, exp.Literal):
                rest = rest.replace(
                    f"within the {limit.expression}-row limit", "within the limit"
                )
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
        rf"\b{days} (?:calendar )?days (?:apart|before the latest (?:available date|snapshot|date))\b",
        "interval",
        rest,
    )
    if _prices(facts):
        rest = re.sub(
            r"\btwo (?:daily )?(?:snapshot prices|endpoint prices|price_usd values|exact observed days)\b",
            "prices",
            rest,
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
            r" (?:were unchanged|held the same (?:market cap )?rank|held their ranks?|kept the same rank|"
            r"stayed put|did not change rank|remained unchanged)",
            text,
        )
    )


def _count_details(text: str, facts: Evidence) -> bool:
    """Verify a dated count and its optional list as a set of (coin, rank) pairs."""
    first, last = facts.dates
    unchanged = [m for m in facts.moves if m.change == 0]
    count, total = len(unchanged), len(facts.moves)
    headline, _, members = text.partition(": ")
    headline = headline.removesuffix(f" from {first} to {last}")
    if not _unchanged(headline, count, total):
        return False
    if not members:
        return True
    if not all(m.before is not None for m in unchanged):
        return False
    aliases = _aliases(facts.moves)
    remaining = set(unchanged)
    for member in re.split(r", (?:and )?| and ", members):
        item = re.fullmatch(r"(.+) \((?:rank )?(\d+)\)", member)
        if not item:
            return False
        move = aliases.get(item[1])
        if move not in remaining or item[2] != str(move.before):
            return False
        remaining.remove(move)
    return not remaining


def _count_context(
    text: str, moves: tuple[Move, ...], aliases: dict[str, Move | None]
) -> bool:
    """Check denominators, changed totals and any example transitions."""
    total = len(moves)
    changed = sum(m.change != 0 for m in moves)
    if re.fullmatch(
        rf"the table (?:lists|shows) all {total} coins(?: present on both dates)? with their prior and current ranks",
        text,
    ):
        return True
    claim, _, examples = text.partition(", for example ")
    if not re.fullmatch(
        rf"the other {changed}(?: of the {total} coins present on both dates)? changed rank",
        claim,
    ):
        return False
    if examples:
        for example in examples.split(" and "):
            part = re.fullmatch(r"(.+?)(?: moved)? from (\d+) to (\d+)", example)
            move = aliases.get(part[1]) if part else None
            if (
                not move
                or not move.change
                or (part[2], part[3]) != (str(move.before), str(move.after))
            ):
                return False
    return True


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
    gerund = "gaining" if rise else "(?:dropping|losing)"
    signed = re.escape(f"{n:+d}")
    amount = _count(abs(n))
    places = rf"{amount} (?:places?|spots?|positions?)"
    extreme = (max if rise else min)(m.change for m in moves)
    if "the most" in clause and (
        n != extreme or sum(m.change == n for m in moves) != 1
    ):
        return False
    head = rf"{verb}(?: the most)?(?: in market cap rank)?"
    clause = clause.replace("the most: from ", "the most, from ").replace(
        f", a change of {n:+d} places", f" ({n:+d} places)"
    )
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
        signed = re.escape(f"{n:+d}")
        match = re.fullmatch(
            rf"(?:two|2) coins {tie},? at {signed} places(?: each)?: (.+)", text
        )
        if not match:
            match = re.fullmatch(
                rf"(.+) {tie}(?:, each (?:{direction} {abs(n)}|at {signed}) places)?",
                text,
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


def _leader(
    text: str, moves: tuple[Move, ...], aliases: dict[str, Move | None]
) -> Move | None:
    """A superlative with a rank pair, or the next largest decline."""
    match = re.fullmatch(
        r"(the biggest (?:rank gainer|mover up|mover down|faller) was|next largest drop:) "
        r"(.+?), (up|rising|which rose|down|falling|which fell) (\d+)(?: places?)? "
        r"from (?:rank )?(\d+) to (?:rank )?(\d+)",
        text,
    )
    if not match:
        return None
    move = aliases.get(match[2])
    rising = match[1] in ("the biggest rank gainer was", "the biggest mover up was")
    if not move or rising != (match[3] in ("up", "rising", "which rose")):
        return None
    ordered = sorted((m.change for m in moves), reverse=rising)
    index = 1 if match[1] == "next largest drop:" else 0
    if (
        len(ordered) <= index
        or move.change != ordered[index]
        or ordered.count(move.change) != 1
        or move.change == 0
        or rising != (move.change > 0)
        or (match[4], match[5], match[6])
        != (str(abs(move.change)), str(move.before), str(move.after))
    ):
        return None
    return move


def _rank_claim(
    text: str,
    moves: tuple[Move, ...],
    aliases: dict[str, Move | None],
    mentioned: set[Move],
) -> bool:
    if text.startswith(("the biggest ", "next largest drop:")):
        main, _, following = text.partition(", followed by ")
        move = _leader(main, moves, aliases)
        if not move:
            return False
        mentioned.add(move)
        if following:
            second = _leader("next largest drop: " + following, moves, aliases)
            if not second or move.change >= 0:
                return False
            mentioned.add(second)
        return True
    if text.startswith("the remaining coins moved by "):
        remaining = set(moves) - mentioned
        return bool(mentioned and remaining) and all(
            re.fullmatch(
                rf"the remaining coins moved by {abs(move.change)} places?", text
            )
            for move in remaining
        )
    if "tied for" in text or "tie for" in text:
        return _tie(text, aliases, moves)
    if _unchanged(text, sum(m.change == 0 for m in moves), len(moves)):
        return True
    if text.startswith(("the table ", "the other ")):
        return _count_context(text, moves, aliases)
    if text in ("no ties", "there were no ties"):
        return len({m.change for m in moves}) == len(moves)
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
            and _rank_claim(lead, moves, aliases, mentioned)
            and _rank_claim(following, moves, aliases, mentioned)
        )
    if ", while " in text:
        return all(
            _rank_claim(part, moves, aliases, mentioned)
            for part in text.split(", while ")
        )
    # A conjunction can join names or separate movements.
    verbs = r"(?:rose|fell|moved|climbed|gained|dropped|lost|were|held|did)"
    if " and " in text and re.search(rf" {verbs} ", text.partition(" and ")[0]):
        return all(
            _rank_claim(part.removesuffix(","), moves, aliases, mentioned)
            for part in text.split(" and ")
        )
    match = re.fullmatch(
        rf"(.+?) (?:each )?({verbs} .+)",
        text,
    )
    if not match:
        return False
    group = [aliases.get(s) for s in re.split(r", (?:and )?| and ", match[1])]
    if None in group or len(group) != len(set(group)):
        return False
    mentioned.update(group)
    if match[2] in ("were unchanged", "held their ranks", "did not change rank"):
        return all(m.change == 0 for m in group)
    clause = match[2]
    if len(group) > 1 and " (" in clause and clause.endswith(")"):
        clause, _, details = clause[:-1].partition(" (")
        pending = set(group)
        for item in details.split(", "):
            pair = re.fullmatch(r"(.+) (\d+) to (\d+)", item)
            member = aliases.get(pair[1]) if pair else None
            if member not in pending or (pair[2], pair[3]) != (
                str(member.before),
                str(member.after),
            ):
                return False
            pending.remove(member)
        if pending:
            return False
    return all(_movement(clause, m, moves) for m in group)


def _rank_clauses(text: str, facts: Evidence) -> list[str]:
    if not facts.dates:
        return []
    first, last = facts.dates
    days = (last - first).days
    prefix = (
        rf"(?:between {first} and {last}|from {first} to {last}|"
        rf"comparing (?:market cap ranks on )?(?:{first} with {last}|{last} with {first}(?: \({days} (?:calendar )?days earlier\))?)"
        rf"(?: \({days} (?:calendar )?days apart\))?)"
    )
    text = re.sub(
        rf"^{prefix}(?:(?:, among| for) coins present on both dates)?, ", "", text
    )
    return re.split(r"\. |; ", text)


def states_unchanged_count(text: str, facts: Evidence, count: int, total: int) -> bool:
    """Require a count statement. A number in a date or individual rank is insufficient."""
    return any(
        _unchanged(clause, count, total) or _count_details(clause, facts)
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
        amount = rf"(?:{re.escape(f'{n:,.2f}')}|{re.escape(f'{n:,f}')})"
        return rf"(?:\${amount}|{amount} usd)"

    percent = re.escape(f"{abs(pct):.2f}")
    # A repeated, higher precision percentage must agree with the signed result.
    precise = re.search(rf"(?<={percent}%)" r" \(([+-]?\d+\.\d{3,18})%\)", text)
    if precise:
        if abs(Decimal(precise[1]) - pct) > Decimal("1e-12"):
            return False
        text = text[: precise.start()] + text[precise.end() :]
    return bool(
        re.fullmatch(
            rf"{coin}(?:'s usd price)? {verb} (?:by )?(?:about )?{percent}% between "
            rf"(?:the two snapshot dates: from {usd(p)} on {first}(?: \({days} calendar days before(?: {last})?\))? to {usd(q)} on {last}(?: \((?:exactly )?{days} calendar days apart\))?"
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
        mentioned = set()
        return all(
            _count_details(clause, facts)
            or _rank_claim(clause, facts.moves, aliases, mentioned)
            for clause in _rank_clauses(value, facts)
        )
    return _price_answer(value, facts, sql)

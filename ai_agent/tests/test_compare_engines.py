"""The comparison itself: which differences between two results count."""

from datetime import date, datetime
from decimal import Decimal

import pytest

from ai_agent.hosted.compare_engines import market_queries, same_rows, saved_queries

DAY = date(2026, 12, 24)


@pytest.mark.parametrize(
    ("left", "right", "ordered", "expected"),
    [
        ([(1, "a"), (2, "b")], [(2, "b"), (1, "a")], False, True),
        ([(1, "a"), (2, "b")], [(2, "b"), (1, "a")], True, False),
        ([(Decimal("1.50"),)], [(1.5,)], True, True),
        ([(1.0,)], [(1.0 + 1e-10,)], True, True),
        ([(1.0,)], [(1.0 + 1e-6,)], True, False),
        ([(1,), (1,)], [(1,)], False, False),
        ([(None,)], [(0,)], True, False),
        ([(DAY,)], [(datetime(2026, 12, 24),)], True, False),
        ([(None, 2), (3, 1)], [(3, 1), (None, 2)], False, True),
        ([(["a", 1.0],)], [(["a", 1.0],)], True, True),
    ],
)
def test_same_rows(left, right, ordered, expected):
    assert same_rows(left, right, ordered) is expected


def test_every_saved_query_is_included_once():
    queries = saved_queries()
    assert len(queries) >= 184
    assert len(set(queries)) == len(queries)


def test_market_queries_cover_every_window_and_coin():
    assert len(market_queries(["bitcoin", "solana"])) == 1 + 3 * 2 + 2 * 4

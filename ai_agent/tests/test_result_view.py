"""The deterministic check on the answer's optional chart/table view (D057)."""

import pytest

from ai_agent.agent_service.contracts import ResultView
from ai_agent.agent_service.loop import check_result_view
from ai_agent.mcp_server.query_executor import ExecutedQuery


def _result(columns, rows):
    return ExecutedQuery.model_construct(
        columns=tuple(columns), rows=tuple(tuple(r) for r in rows), truncated=False,
        tables=(), stats=None, query_id="q", caveats=(),
    )


DAILY = _result(
    ["snapshot_date", "symbol", "price_usd"],
    [["2026-10-10", "BTC", "82761.8"], ["2026-10-11", "BTC", "83014.9"]],
)


def view(kind, columns=(), x=None, y=None):
    return ResultView(kind=kind, columns=columns, x=x, y=y)


def test_fitting_views_pass():
    assert check_result_view(view("table", ("symbol", "price_usd")), DAILY) is None
    assert check_result_view(view("table"), DAILY) is None
    assert check_result_view(view("line", x="snapshot_date", y="price_usd"), DAILY) is None
    assert check_result_view(view("bar", x="symbol", y="price_usd"), DAILY) is None
    # A chart may also order the table under it; the first paid v4 run sent exactly this.
    assert check_result_view(
        view("line", ("snapshot_date", "price_usd"), "snapshot_date", "price_usd"), DAILY
    ) is None
    # x/y on a table are ignored, not an error.
    assert check_result_view(view("table", ("symbol",), "symbol", "price_usd"), DAILY) is None


@pytest.mark.parametrize(
    ("candidate", "reason"),
    [
        (view("table", ("nope",)), "unknown columns: nope"),
        (view("table", ("symbol", "symbol")), "a column is listed twice"),
        (view("line", x="symbol", y="price_usd"), "symbol is not a date column"),
        (view("bar", x="snapshot_date", y="symbol"), "symbol is not numeric"),
        (view("bar", x="symbol"), "a bar view needs both x and y"),
        (view("bar", ("nope",), "symbol", "price_usd"), "unknown columns: nope"),
    ],
)
def test_misfitting_views_are_rejected(candidate, reason):
    assert check_result_view(candidate, DAILY) == reason


def test_single_row_and_long_bar_are_rejected():
    one = _result(["n"], [[1]])
    assert check_result_view(view("table"), one) == "a view needs at least two result rows"
    many = _result(["s", "v"], [[str(i), i] for i in range(31)])
    assert check_result_view(view("bar", x="s", y="v"), many) == "a bar view takes at most 30 rows"


def test_repeated_dates_are_not_one_line():
    two_coins = _result(
        ["snapshot_date", "price_usd"], [["2026-10-10", 1], ["2026-10-10", 2]]
    )
    assert check_result_view(view("line", x="snapshot_date", y="price_usd"), two_coins) == (
        "snapshot_date repeats a date; a line has one series"
    )

"""Sentences for common result shapes (D085). Expected text was counted by hand from the rows."""

import pytest

from ai_agent.agent_service.claims import supported_answer
from ai_agent.agent_service.grounding import evidence_for, verified_summary

DAY = "2026-12-24"

PRICE_COLUMNS = ("snapshot_date", "price_usd", "prev_price_usd", "price_change_pct")
# Bitcoin's 14 days as recorded on 2026-12-24: 4 rises and 10 falls.
PRICES = (
    ("2026-12-11", 46273.46, 48267.34, -4.130909223503921),
    ("2026-12-12", 48056.6, 46273.46, 3.8534831845295328),
    ("2026-12-13", 47927.38, 48056.6, -0.2688912657158458),
    ("2026-12-14", 46839.06, 47927.38, -2.270768817323208),
    ("2026-12-15", 45548.8, 46839.06, -2.7546667247378465),
    ("2026-12-16", 43978.06, 45548.8, -3.4484772376001236),
    ("2026-12-17", 45090.42103206191, 43978.06, 2.529354482807818),
    ("2026-12-18", 44542.96, 45090.42103206191, -1.2141404305642516),
    ("2026-12-19", 46874.73, 44542.96, 5.234878867502304),
    ("2026-12-20", 46474.2891624375, 46874.73, -0.854278707445368),
    ("2026-12-21", 45584.03, 46474.2891624375, -1.9155950063611593),
    ("2026-12-22", 45069.913634832, 45584.03, -1.1278431616686728),
    ("2026-12-23", 47655.6, 45069.913634832, 5.737056401123574),
    ("2026-12-24", 46974.9121, 47655.6, -1.4283481899294044),
)
PRICE_SUMMARY = (
    "The price rose from $46,273.46 on 2026-12-11 to $46,974.91 on 2026-12-24 (+1.52%). "
    "It rose on 4 days and fell on 10. The largest daily moves were +5.74% on 2026-12-23 "
    "and -4.13% on 2026-12-11."
)

CAP_COLUMNS = (
    "snapshot_date",
    "coin_id",
    "symbol",
    "coin_name",
    "coin_rank",
    "market_cap_usd",
)
CAPS = (
    (DAY, "bitcoin", "BTC", "Bitcoin", 1, 945566960253.519),
    (DAY, "ethereum", "ETH", "Ethereum", 2, 186585764078.83447),
    (DAY, "tether", "USDT", "Tether USDt", 3, 169759352568.75418),
)

RANK_COLUMNS = (
    "snapshot_date",
    "symbol",
    "coin_name",
    "current_mc_rank",
    "mc_rank_improvement_30d",
)
RANKS = (
    (DAY, "USDS", "USDS", 14, 4),
    (DAY, "LEO", "UNUS SED LEO", 12, 2),
    (DAY, "USDC", "USDC", 4, 1),
)


def swap(rows, row, column, value):
    changed = [list(r) for r in rows]
    changed[row][column] = value
    return tuple(map(tuple, changed))


# "What are the 5 worst performing coins in the last 60 days?" Recreate the
# displayed values with sample prices. The screenshot rounded both USD and %.
WINDOW_COLUMNS = (
    "name",
    "symbol",
    "start_date",
    "end_date",
    "observed_days",
    "start_price_usd",
    "end_price_usd",
    "window_price_change_pct",
)
WINDOW_ROWS = tuple(
    (
        name,
        symbol,
        "2026-10-27",
        "2026-12-26",
        61,
        start,
        end,
        (end - start) * 100 / start,
    )
    for name, symbol, start, end in (
        ("Solana", "SOL", 100.10, 59.87),
        ("Bitcoin", "BTC", 79797, 48988),
        ("Wrapped Bitcoin", "WBTC", 79658, 48988),
        ("XRP", "XRP", 1.298, 0.802),
        ("BNB", "BNB", 922.89, 578.49),
    )
)


def test_price_drops_compare_only_the_coins_shown_over_the_same_window():
    expected = (
        "From 2026-10-27 to 2026-12-26, all 5 coins shown fell. "
        "Solana had the largest drop (-40.19%) and BNB the smallest (-37.32%)."
    )
    facts = evidence_for(WINDOW_COLUMNS, WINDOW_ROWS, False)
    assert facts.summary == expected
    assert supported_answer(expected, facts, None)
    assert verified_summary(WINDOW_COLUMNS, WINDOW_ROWS[::-1], False) == expected
    assert not supported_answer(expected.replace("Solana", "Bitcoin"), facts, None)
    assert "truncated" in verified_summary(WINDOW_COLUMNS, WINDOW_ROWS, True)


@pytest.mark.parametrize(
    "rows",
    [
        swap(WINDOW_ROWS, 1, 0, "Solana"),
        swap(WINDOW_ROWS, 1, 2, "2026-10-28"),
        swap(WINDOW_ROWS, 1, 4, 62),
        swap(WINDOW_ROWS, 1, 5, 0),
        swap(WINDOW_ROWS, 1, 6, None),
        swap(WINDOW_ROWS, 1, 7, -40.1),
        (WINDOW_ROWS[0], ("Other", "OTH", *WINDOW_ROWS[0][2:]), *WINDOW_ROWS[2:]),
    ],
)
def test_uncertain_window_or_tied_extreme_does_not_claim_one_leader(rows):
    assert verified_summary(WINDOW_COLUMNS, rows, False) == "The table shows 5 rows."


def test_window_gains_and_mixed_results():
    first = ("A", "AAA", "2026-12-01", DAY, 20, 100, 125, 25)
    second = ("B", "BBB", "2026-12-01", DAY, 24, 100, 120, 20)
    assert verified_summary(WINDOW_COLUMNS, (first, second), False) == (
        "From 2026-12-01 to 2026-12-24, both coins shown rose. "
        "A had the largest gain (+25%) and B the smallest (+20%)."
    )
    mixed = (first, (*second[:6], 80, -20))
    assert verified_summary(WINDOW_COLUMNS, mixed, False) == (
        "From 2026-12-01 to 2026-12-24, A rose 25% and B fell 20%."
    )
    third = ("C", "CCC", "2026-12-01", DAY, 24, 100, 90, -10)
    assert verified_summary(WINDOW_COLUMNS, (third, *mixed), False) == (
        "From 2026-12-01 to 2026-12-24, A had the largest gain (+25%) "
        "and B the largest drop (-20%)."
    )


def test_one_coin_over_a_window_reads_as_a_sentence():
    row = ("Chainlink", "LINK", "2026-12-17", DAY, 8, 20, 19, -5)
    assert verified_summary(WINDOW_COLUMNS, (row,), False) == (
        "Chainlink fell from $20.00 on 2026-12-17 to $19.00 on 2026-12-24 (-5%)."
    )


def test_daily_prices_state_the_endpoints_counts_and_largest_moves():
    assert verified_summary(PRICE_COLUMNS, PRICES, False) == PRICE_SUMMARY
    assert verified_summary(PRICE_COLUMNS, PRICES[::-1], False) == PRICE_SUMMARY


def test_the_wrong_day_count_a_model_wrote_is_still_rejected():
    facts = evidence_for(PRICE_COLUMNS, PRICES, False)
    assert supported_answer(PRICE_SUMMARY, facts, None)
    assert not supported_answer("There were 8 down days and 6 up days.", facts, None)


def test_a_missing_daily_change_is_counted_and_never_treated_as_flat():
    rows = swap(swap(PRICES[:4], 1, 2, None), 1, 3, None)
    assert verified_summary(PRICE_COLUMNS, rows, False) == (
        "The price rose from $46,273.46 on 2026-12-11 to $46,839.06 on 2026-12-14 (+1.22%). "
        "It fell on 3 days. The largest daily move was -4.13% on 2026-12-11. "
        "Daily change is missing for 1 of the 4 dates."
    )


def test_highest_and_lowest_are_not_claimed_for_dates_the_table_leaves_out():
    columns, rows = PRICE_COLUMNS[:2], tuple(row[:2] for row in PRICES)
    ends = (
        "The price rose from $46,273.46 on 2026-12-11 to $46,974.91 on 2026-12-24 (+1.52%)."
    )
    assert verified_summary(columns, (rows[0], rows[-1]), False) == ends
    without_the_13th = rows[:2] + rows[3:]
    assert verified_summary(columns, without_the_13th, False) == (
        f"{ends} Of the 13 dates shown, the highest was $48,056.60 on 2026-12-12 "
        "and the lowest was $43,978.06 on 2026-12-16."
    )


def test_prices_without_daily_changes_give_the_range():
    rows = tuple(row[:2] for row in PRICES)
    assert verified_summary(PRICE_COLUMNS[:2], rows, False) == (
        "The price rose from $46,273.46 on 2026-12-11 to $46,974.91 on 2026-12-24 (+1.52%). "
        "The highest was $48,056.60 on 2026-12-12 and the lowest was $43,978.06 on 2026-12-16."
    )


@pytest.mark.parametrize(
    "rows",
    [
        (*PRICES, PRICES[-1]),  # one date twice, so perhaps two coins
        swap(PRICES, 5, 1, None),  # a missing price
        swap(PRICES, 5, 1, 2000.0),  # the next day's previous price disagrees
        swap(PRICES, 5, 3, 3.45),  # the change has the wrong sign
    ],
)
def test_inconsistent_prices_get_no_story(rows):
    assert "rose" not in verified_summary(PRICE_COLUMNS, rows, False)


def test_a_different_coin_each_day_is_not_one_price_series():
    columns = ("snapshot_date", "coin_name", "price_usd")
    rows = (("2026-12-23", "Bitcoin", 47655.6), (DAY, "Ethereum", 1500.0))
    assert "rose" not in verified_summary(columns, rows, False)
    assert "fell" not in verified_summary(columns, rows, False)
    same = (("2026-12-23", "Bitcoin", 47655.6), (DAY, "Bitcoin", 46974.9121))
    assert verified_summary(columns, same, False).startswith(
        "Bitcoin fell from $47,655.60 on 2026-12-23 to $46,974.91 on 2026-12-24 (-1.43%)."
    )


def test_market_cap_list_names_each_coin_rank_and_value():
    assert verified_summary(CAP_COLUMNS, CAPS, False) == (
        "Market cap ranks on 2026-12-24: #1 Bitcoin ($945.57 billion), "
        "#2 Ethereum ($186.59 billion) and #3 Tether USDt ($169.76 billion)."
    )


@pytest.mark.parametrize(
    "rows",
    [
        swap(CAPS, 1, 0, "2026-12-23"),  # two dates
        swap(CAPS, 1, 3, "Bitcoin"),  # one coin twice
        swap(CAPS, 1, 4, 1),  # one rank twice
        swap(CAPS, 1, 5, None),
        CAPS[::-1],  # sorted by something else, so perhaps not a market cap question
    ],
)
def test_unclear_market_cap_lists_stay_generic(rows):
    assert verified_summary(CAP_COLUMNS, rows, False) == "The table shows 3 rows."


def test_rank_changes_name_each_coin_with_its_signed_move():
    assert verified_summary(RANK_COLUMNS, RANKS, False) == (
        "Compared with 30 days before 2026-12-24, USDS rose to rank 14 (+4 places), "
        "UNUS SED LEO rose to rank 12 (+2 places) and USDC rose to rank 4 (+1 place)."
    )
    mixed = swap(swap(RANKS, 1, 4, -2), 2, 4, 0)
    assert verified_summary(RANK_COLUMNS, mixed, False).endswith(
        "USDS rose to rank 14 (+4 places) and UNUS SED LEO fell to rank 12 (-2 places). "
        "1 of the 3 coins shown kept the same rank."
    )


def test_rank_change_with_an_unclear_sign_or_null_stays_generic():
    columns = (*RANK_COLUMNS[:-1], "rank_change_30d")
    assert verified_summary(columns, RANKS, False) == "The table shows 3 rows."
    assert (
        verified_summary(RANK_COLUMNS, swap(RANKS, 0, 4, None), False)
        == "The table shows 3 rows."
    )


def test_one_row_leads_with_the_coin_and_date_and_reads_like_prose():
    columns = (
        "snapshot_date",
        "coin_id",
        "symbol",
        "wkly_roll_avg_price",
        "wkly_roll_avg_volume",
    )
    row = (DAY, "solana", "SOL", 58.61988631428572, 2035588775.2135143)
    assert verified_summary(columns, (row,), False) == (
        "SOL on 2026-12-24: 7-snapshot average price $58.62, "
        "7-snapshot average 24h volume $2.04 billion."
    )


def test_flat_ranks_alone_get_one_sentence():
    flat = tuple((*row[:4], 0) for row in RANKS)
    assert verified_summary(RANK_COLUMNS, flat, False) == (
        "Compared with 30 days before 2026-12-24, all 3 coins shown kept the same rank."
    )


def test_a_renamed_average_keeps_its_unit_and_other_columns_do_not_gain_one():
    columns = (
        "coin_name",
        "snapshot_date",
        "roll_avg_price_7_snapshots",
        "roll_avg_volume_7_snapshots",
    )
    row = ("Solana", DAY, 58.61988631428572, 2035588775.2135143)
    assert verified_summary(columns, (row,), False) == (
        "Solana on 2026-12-24: 7-snapshot average price $58.62, "
        "7-snapshot average 24h volume $2.04 billion."
    )
    counts = (
        "price_days",
        "volume_coverage_pct",
        "price_change_rank",
        "rolling_avg_price_30_days_count",
    )
    assert "$" not in verified_summary(counts, ((45, 95.5, 3, 30),), False)


@pytest.mark.parametrize(
    ("value", "shown"),
    [
        (1.00021234, "$1.0002"),  # a stablecoin's drift must survive rounding
        (0.99981234, "$0.9998"),
        (0.0000012, "$0.0000012"),
        (999999.999, "$1.00 million"),
        (999999999.0, "$1.00 billion"),
        (1204.5, "$1,204.50"),
    ],
)
def test_money_keeps_meaningful_digits(value, shown):
    assert verified_summary(("price_usd",), ((value,),), False) == f"Price {shown}."


def test_a_tiny_change_never_rounds_to_zero():
    assert (
        verified_summary(("change_pct",), ((-0.00312345,),), False)
        == "Change -0.003123%."
    )


def test_truncated_results_get_no_story():
    assert verified_summary(PRICE_COLUMNS, PRICES, True) == (
        "Showing 14 rows from a truncated result."
    )


# "What was the 5 sharpest one day drops in the last 60 days?" asked on the live site on
# 2026-12-27. The prices are Trino's.
DROP_DAY = "2026-12-05"
DROP_COLUMNS = (
    "snapshot_date",
    "name",
    "symbol",
    "prev_price_usd",
    "price_usd",
    "price_change_pct",
)


def move(day, name, symbol, before, after):
    return (day, name, symbol, before, after, (after - before) * 100 / before)


DROPS = (
    move(DROP_DAY, "Monero", "XMR", 361.33983159999997, 267.4),
    move(DROP_DAY, "Dogecoin", "DOGE", 0.05712, 0.04623),
    move(DROP_DAY, "Solana", "SOL", 69.209, 57.515752748),
    move(DROP_DAY, "Wrapped Bitcoin", "WBTC", 53154.572734999994, 44764.244909904),
    move(DROP_DAY, "Bitcoin", "BTC", 52982.46, 44858.4),
)


def test_one_day_drops_name_the_largest_and_their_shared_date():
    expected = (
        "The largest one-day drop shown was Monero's, -26.00% on 2026-12-05. "
        "All 5 were on that date."
    )
    facts = evidence_for(DROP_COLUMNS, DROPS, False)
    assert facts.summary == expected
    assert supported_answer(expected, facts, None)
    assert verified_summary(DROP_COLUMNS, DROPS[::-1], False) == expected
    assert "truncated" in verified_summary(DROP_COLUMNS, DROPS, True)


def test_one_day_drops_on_different_dates_may_repeat_a_coin():
    rows = (
        DROPS[0],
        move("2026-11-11", "Zcash", "ZEC", 1153.6452697999998, 985.499),
        move("2026-11-21", "Zcash", "ZEC", 846.61, 732.647978),
    )
    assert verified_summary(DROP_COLUMNS, rows, False) == (
        "The largest one-day drop shown was Monero's, -26.00% on 2026-12-05."
    )


def test_one_day_gains_have_a_plus_sign():
    rows = (move(DAY, "A", "AAA", 100, 120.25), move(DAY, "B", "BBB", 100, 110))
    assert verified_summary(DROP_COLUMNS, rows, False) == (
        "The largest one-day gain shown was A's, +20.25% on 2026-12-24. "
        "Both were on that date."
    )


@pytest.mark.parametrize(
    "rows",
    [
        swap(DROPS, 1, 0, None),
        swap(DROPS, 1, 1, ""),
        swap(DROPS, 1, 5, -10),
        swap(DROPS, 1, 5, None),
        (*DROPS[:4], move(DROP_DAY, "Other", "OTH", 100, 101)),
        (*DROPS[:4], ("2026-12-04", "Other", "OTH", *DROPS[0][3:])),
    ],
)
def test_uncertain_one_day_moves_do_not_claim_a_leader(rows):
    assert verified_summary(DROP_COLUMNS, rows, False) == "The table shows 5 rows."


def test_one_day_moves_need_their_dates():
    rows = tuple(row[1:] for row in DROPS)
    assert verified_summary(DROP_COLUMNS[1:], rows, False) == "The table shows 5 rows."


def test_one_coins_sharpest_drops_are_not_read_as_a_price_trend():
    rows = (
        move("2026-12-05", "Bitcoin", "BTC", 100, 84.7),
        move("2026-11-02", "Bitcoin", "BTC", 90, 82.35),
        move("2026-11-20", "Bitcoin", "BTC", 95, 89.3),
    )
    assert verified_summary(DROP_COLUMNS, rows, False) == (
        "The largest one-day drop shown was Bitcoin's, -15.30% on 2026-12-05."
    )
    # Two dates are usually the ends of a period, so they keep the price change.
    ends = verified_summary(DROP_COLUMNS, rows[:2], False)
    assert ends.startswith("Bitcoin rose from $82.35 on 2026-11-02")

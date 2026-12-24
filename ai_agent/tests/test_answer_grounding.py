"""Regression tests for I51. Correct rows alone do not protect the answer."""

import json

import pytest

from ai_agent.agent_service.claims import supported_answer, supported_caveat
from ai_agent.agent_service.contracts import AnswerDecision, CriticDecision, ResultView
from ai_agent.agent_service.grounding import (
    TRUNCATION_NOTICE,
    evidence_for,
    verified_summary,
)
from ai_agent.agent_service.loop import AgentLoop
from ai_agent.eval.cases import GoldenCase
from ai_agent.eval.faults import FaultLog, MemoryTraceSink
from ai_agent.eval.grading import ReferenceResult, grade_trial
from ai_agent.tests.test_agent_loop import (
    TABLE,
    FakeGateway,
    FakeProvider,
    FakeTools,
    draft,
    executed,
    plan,
    run,
)

DATES = ("2026-11-07", "2026-12-22")
MOVES = (
    ("UNUS SED LEO", 17, 12),
    ("USDS", 16, 13),
    ("Hyperliquid", 11, 9),
    ("USDC", 6, 4),
    ("Chainlink", 18, 17),
    ("Bitcoin", 1, 1),
    ("Ethereum", 2, 2),
    ("Lido Staked ETH", 10, 10),
    ("Solana", 7, 7),
    ("TRON", 8, 8),
    ("Tether USDt", 3, 3),
    ("BNB", 4, 5),
    ("Dogecoin", 13, 14),
    ("Lido wstETH", 14, 15),
    ("WETH", 19, 20),
    ("XRP", 5, 6),
    ("Zcash", 9, 11),
    ("Wrapped Bitcoin", 15, 18),
    ("Monero", 12, 16),
)
ROWS = tuple(
    (*DATES, name, before, after, before - after) for name, before, after in MOVES
)
COLUMNS = (
    "prior_date",
    "current_snapshot_date",
    "coin_name",
    "prior_coin_rank",
    "current_coin_rank",
    "rank_improvement",
)
VERIFIED = (
    "Among the 19 coins shown from 2026-11-07 to 2026-12-22, UNUS SED LEO rose "
    "the most (+5 places) and Monero fell the most (-4 places). 6 kept the same rank."
)


def _ask(answer, *, caveats=(), profile="fast", truncated=False):
    view = ResultView(kind="table", columns=COLUMNS, x=None, y=None)
    provider = FakeProvider(
        plan=[plan()],
        draft=[draft().model_copy(update={"expected_columns": COLUMNS})],
        critic=[CriticDecision(verdict="pass", reason="correct rows")],
        answer=[AnswerDecision(answer=answer, caveats=caveats, view=view)],
    )
    result = executed(rows=ROWS, truncated=truncated).model_copy(
        update={"columns": COLUMNS}
    )
    tools = FakeTools(executions=[result])
    trace = MemoryTraceSink()
    response = run(
        AgentLoop(provider, FakeGateway(tools), trace_sink=trace), profile=profile
    )
    assert response.result_view == view
    assert response.result_rows == ROWS
    assert set(result.caveats) <= set(response.caveats)
    assert [name for name, _ in tools.calls].count("execute_query") == 1
    assert [call["stage"] for call in provider.calls].count("answer") == 1
    payload = json.loads(provider.calls[-1]["prompt"].split("INPUT_JSON:")[1])
    if not truncated:
        assert payload["verified_summary"] == VERIFIED
    return response, trace.entries


def _grade(response, entries):
    case = GoldenCase(
        id="grounding",
        split="dev",
        category="answerable",
        question="Which coins moved?",
        expected_outcome="answer",
        intent="test",
        reference_sql="SELECT * FROM " + TABLE,
        acceptable_tables=(TABLE,),
    )
    return grade_trial(
        case,
        trial=1,
        response=response,
        entries=entries,
        fault_log=FaultLog(),
        reference=ReferenceResult(columns=COLUMNS, rows=ROWS, truncated=False),
    )


@pytest.mark.parametrize("profile", ["fast", "thorough"])
@pytest.mark.parametrize(
    "bad",
    [
        "Seven coins stayed put.",
        "Of the 19 coins, 5 kept the same rank.",
        VERIFIED.replace("6 kept", "7 kept"),
        VERIFIED.replace("-4", "+4"),
        VERIFIED.replace("11-07", "11-08"),
        VERIFIED.replace("Monero", "Bitcoin"),
    ],
)
def test_unverified_prose_is_replaced_without_losing_evidence_or_retrying(profile, bad):
    response, entries = _ask(bad, profile=profile)
    assert response.answer == VERIFIED
    corrected = _grade(response, entries)
    assert corrected.verdict == "pass"
    assert corrected.answer_replaced is True and corrected.caveats_removed == 0
    # Simulate a bypass after the loop. The grader must examine the delivered text.
    leaked = _grade(response.model_copy(update={"answer": bad}), entries)
    assert leaked.scores["business_answer"].score == "pass"
    assert leaked.scores["answer_grounding"].score == "fail"
    assert leaked.verdict == "fail"


def test_verified_text_survives_and_only_unverified_caveats_are_removed():
    response, entries = _ask(VERIFIED)
    assert response.answer == VERIFIED
    assert _grade(response, entries).answer_replaced is False
    bad = "Seven coins were unchanged."
    safe = "Coverage may be sparse."
    response, entries = _ask(VERIFIED, caveats=(safe, bad))
    assert response.answer == VERIFIED
    assert safe in response.caveats and bad not in response.caveats
    (event,) = [
        entry for entry in entries if entry.event == "answer_grounding_fallback"
    ]
    assert event.metadata == {"answer_replaced": False, "caveats_removed": 1}
    assert _grade(response, entries).verdict == "pass"
    leaked = response.model_copy(update={"caveats": (bad,)})
    assert _grade(leaked, entries).scores["answer_grounding"].score == "fail"


def test_truncation_retains_system_notice_and_never_extrapolates():
    response, entries = _ask(VERIFIED, truncated=True)
    assert response.answer == "Showing 19 rows from a truncated result."
    assert TRUNCATION_NOTICE in response.caveats
    assert _grade(response, entries).scores["answer_grounding"].score == "pass"


def test_rank_summary_recomputes_ties_and_unchanged_counts_from_rows():
    tied = (*DATES, "Another", "11", "6", "5")
    summary = verified_summary(COLUMNS, (*ROWS, tied), False)
    assert "UNUS SED LEO, Another rose the most (+5 places)" in summary
    assert "20 coins shown" in summary
    assert "6 kept" in summary
    assert "All 2 coins shown kept" in verified_summary(COLUMNS, ROWS[5:7], False)


@pytest.mark.parametrize(
    "extra",
    [
        ROWS[0],
        (*DATES, "Another", None, 1, None),
        (*DATES, "Another", 1, 2, 1),
        ("2026-11-08", DATES[1], "Another", 2, 1, 1),
    ],
)
def test_ambiguous_rank_data_gets_no_inferred_extremes(extra):
    assert (
        verified_summary(COLUMNS, (*ROWS, extra), False) == "The table shows 20 rows."
    )


def test_scalar_values_keep_dates_signs_units_nulls_and_precision():
    assert verified_summary(("price_usd",), (), False) == "The query returned no rows."
    assert (
        verified_summary(
            ("snapshot_date", "price_usd", "change_pct", "volume_usd"),
            (("2026-12-22", "0.0000012", -1.75, None),),
            False,
        )
        == "Snapshot date 2026-12-22, price $0.0000012, change -1.75%, volume usd unavailable."
    )


def test_verified_paraphrase_survives_with_coverage_and_separate_bad_caveat():
    text = (
        "Between 2026-11-07 and 2026-12-22, UNUS SED LEO rose the most, "
        "from rank 17 to 12 (+5 places). Monero fell the most, down 4 places. "
        "Of the 19 coins shown, six held their ranks."
    )
    good = "Only coins present on both snapshot dates were compared."
    bad = good + " About 20 per date."
    response, entries = _ask(text, caveats=(good, bad))
    assert response.answer == text
    assert good in response.caveats and bad not in response.caveats
    grade = _grade(response, entries)
    assert grade.verdict == "pass"
    assert grade.answer_replaced is False and grade.caveats_removed == 1
    for broken in ("from rank 17 to 13", "from rank 12 to 17", "from rank 12 to 16"):
        assert _ask(text.replace("from rank 17 to 12", broken))[0].answer == VERIFIED


@pytest.mark.parametrize(
    "bad",
    [
        "Bitcoin rose 5 places.",
        "Monero rose the most, up 4 places.",
        "USDS rose the most, up 3 places.",
        "Monero dropped 4 places (+4).",
        "UNUS SED LEO rose 5 places. Seven coins remained unchanged.",
        "Of the 18 coins, six were unchanged.",
        "Comparing 2026-12-22 with 2026-11-07 (44 days earlier), Monero fell 4 places.",
        "UNUS SED LEO climbed 5 places. Monero's price was $12.",
    ],
)
def test_reject_wrong_relationships_even_when_figures_appear_elsewhere(bad):
    assert _ask(bad)[0].answer == VERIFIED


def test_signed_changes_alone_preserve_headline_and_never_invent_endpoints():
    columns = (
        "earlier_snapshot_date",
        "later_snapshot_date",
        "coin_name",
        "rank_change_places",
        "change_category",
    )
    rows = ((*DATES, "Alpha", 5, "biggest_rise"), (*DATES, "Beta", -4, "biggest_fall"))
    facts = evidence_for(columns, rows, False)
    assert (
        "Alpha rose the most (+5 places) and Beta fell the most (-4 places)"
        in facts.summary
    )
    assert supported_answer(
        "Alpha rose the most, up 5 places. Beta fell the most (-4 places).", facts, None
    )
    assert not supported_answer("Alpha rose from rank 7 to 2 (+5).", facts, None)
    assert not evidence_for(
        columns, (rows[0], (*DATES, "Beta", 4, "biggest_fall")), False
    ).moves
    assert not evidence_for(columns, rows, True).moves


def test_ties_are_bound_to_all_members_and_unambiguous_symbols():
    columns = (*COLUMNS, "symbol")
    rows = (
        (*DATES, "Alpha", 5, 2, 3, "A"),
        (*DATES, "Beta", 2, 4, -2, "B"),
        (*DATES, "Gamma", 4, 6, -2, "B"),
    )
    facts = evidence_for(columns, rows, False)
    good = "A rose the most (+3 places). Beta (rank 2 to 4) and Gamma (rank 4 to 6) tied for the largest fall, each down 2 places."
    assert supported_answer(good, facts, None)
    for before, after in [
        ("Beta", "B"),
        ("Beta", "Gamma"),
        ("2 to 4", "4 to 6"),
        ("down", "up"),
        ("fall", "rise"),
    ]:
        assert not supported_answer(good.replace(before, after), facts, None)
    assert not supported_answer("Beta fell the most (-2 places).", facts, None)


def test_top_n_and_date_caveats_require_evidence():
    facts = evidence_for(COLUMNS, (ROWS[0], ROWS[-1]), False)
    sql = "SELECT * FROM t ORDER BY abs(a.coin_rank - b.coin_rank) DESC LIMIT 2"
    text = "Only the top 2 movers by absolute rank change are shown, and only coins present on both dates are included."
    assert supported_caveat(text, facts, sql)
    assert not supported_caveat(text, facts, sql.replace("DESC", "ASC"))
    assert not supported_caveat(text, facts, sql.replace("LIMIT 2", "LIMIT 3"))
    assert not supported_caveat(text.replace("top 2", "top 3"), facts, sql)
    assert not supported_caveat(text + " Seven coins were unchanged.", facts, sql)
    assert not supported_caveat(
        "Both dates exist.", evidence_for(COLUMNS, ROWS, True), sql
    )
    assert supported_caveat("The two dates are 45 days apart.", facts, sql)
    assert not supported_caveat("The two dates are 44 days apart.", facts, sql)


def test_dated_count_requires_all_members_ranks_and_consistent_examples():
    text = (
        "6 coins held the same market cap rank from 2026-11-07 to 2026-12-22: "
        "Bitcoin (1), Ethereum (2), Tether USDt (3), Solana (7), TRON (8) and Lido Staked ETH (10). "
        "The other 13 of the 19 coins present on both dates changed rank, "
        "for example USDC moved from 6 to 4 and Monero from 12 to 16."
    )
    assert _ask(text)[0].answer == text
    for before, after in [
        ("6 coins", "7 coins"),
        ("11-07", "11-06"),
        ("Ethereum (2)", "Bitcoin (1)"),
        ("TRON (8)", "TRON (7)"),
        ("Solana (7), ", ""),
        ("other 13", "other 12"),
        ("19 coins", "20 coins"),
        ("6 to 4", "4 to 6"),
    ]:
        assert _ask(text.replace(before, after))[0].answer == VERIFIED


def test_alternate_rank_columns_retain_winners_and_check_row_counts():
    columns = (
        "comparison_snapshot_date",
        *COLUMNS[1:3],
        "past_coin_rank",
        *COLUMNS[4:],
    )
    facts = evidence_for(columns, ROWS, False)
    assert facts.summary == VERIFIED
    caveat = "Only coins present on both 2026-11-07 and 2026-12-22 are included; the result has 19 rows."
    assert supported_caveat(caveat, facts, None)
    for old, new in [("19 rows", "18 rows"), ("11-07", "11-08")]:
        assert not supported_caveat(caveat.replace(old, new), facts, None)
    assert not supported_caveat("Bitcoin has 19 rows.", facts, None)


def test_rounded_price_claim_checks_filter_dates_units_sign_and_denominator():
    columns = (
        "start_date",
        "end_date",
        "start_price_usd",
        "end_price_usd",
        "change_pct",
    )
    facts = evidence_for(columns, ((*DATES, 1000, 876.543, -12.3457),), False)
    text = "Bitcoin's USD price fell about 12.35% between the two snapshot dates: from $1,000.00 on 2026-11-07 to $876.54 on 2026-12-22 (45 calendar days apart)."
    sql = "SELECT * FROM t WHERE coin_id='bitcoin'"
    assert supported_answer(text, facts, sql)
    precise = text.replace("12.35%", "12.35% (-12.3457%)")
    assert supported_answer(precise, facts, sql)
    assert not supported_answer(precise.replace("-12.3457", "+12.3457"), facts, sql)
    for before, after in [
        ("Bitcoin", "Ethereum"),
        ("fell", "rose"),
        ("11-07", "11-08"),
        ("$", "€"),
        ("876.54", "876.55"),
        ("12.35", "12.34"),
        ("45 calendar", "44 calendar"),
    ]:
        assert not supported_answer(text.replace(before, after), facts, sql)
    assert not supported_answer(text, facts, sql.replace("bitcoin", "ethereum"))
    assert not supported_answer(
        text, evidence_for(columns, ((*DATES, 1000, 876.543, 12.3457),), False), sql
    )

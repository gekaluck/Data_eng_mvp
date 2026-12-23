"""Offline end-to-end eval runs: real AgentLoop, oracle provider, canned MCP tools."""

import asyncio
import json
import re
from datetime import date, timedelta

from ai_agent.eval.cases import GoldenCase, GoldenSet, load_golden_set
from ai_agent.eval.faults import FaultInjectingGateway
from ai_agent.eval.grading import ReferenceResult, compare_results
from ai_agent.eval.oracle import (
    OracleProvider,
    oracle_view,
    reference_columns,
    reference_tables,
)
from ai_agent.eval.report import render_comparison, render_run, summarize_run
from ai_agent.eval.runner import allow_list_sha256, reference_results, run_cases
from ai_agent.tests.eval_fixtures import TABLE, CannedGateway, CannedTools, executed

PRICE_SQL = f"SELECT price_usd FROM {TABLE} WHERE coin_id = 'bitcoin'"
COUNT_SQL = f"SELECT count(*) AS coins FROM {TABLE}"


def _case(case_id, **fields):
    base = {"id": case_id, "split": "dev", "category": "answerable", "intent": "test", "expected_outcome": "answer"}
    base.update(fields)
    return GoldenCase.model_validate(base)


CASES = (
    _case("price", question="Bitcoin price?", reference_sql=PRICE_SQL, acceptable_tables=(TABLE,)),
    _case(
        "price-retry",
        split="heldout",
        category="retry",
        question="Bitcoin price, flaky engine?",
        reference_sql=PRICE_SQL,
        acceptable_tables=(TABLE,),
        expect_retry=True,
        fault={"kind": "tool_error", "tool": "execute_query", "code": "ENGINE_ERROR", "message": "worker down", "retryable": True},
    ),
    _case("refuse", category="unanswerable", question="Which exchange?", expected_outcome="refusal"),
    _case(
        "drift",
        category="schema_drift",
        question="Bitcoin price, column dropped?",
        expected_outcome="refusal",
        expect_error_codes=("ENGINE_ERROR",),
        fault={"kind": "drop_column_at_execute", "table": TABLE, "column": "price_usd"},
        probe_sql=PRICE_SQL,
    ),
    _case("broken", question="Count on a gap day?", reference_sql=COUNT_SQL, acceptable_tables=(TABLE,)),
)
GOLDEN = GoldenSet(version="2026-11-26.1", content_sha256="0" * 64, cases=CASES)


def _tools():
    return CannedTools(
        {
            PRICE_SQL: executed(("price_usd",), ((65000.5,),)),
            COUNT_SQL: executed(("coins",), ()),  # empty reference -> preflight skip
        }
    )


def _run(provider, tools, trials=1):
    return asyncio.run(
        run_cases(
            GOLDEN,
            CASES,
            provider=provider,
            gateway=CannedGateway(tools),
            profile="fast",
            trials=trials,
            splits=("dev", "heldout"),
            progress=lambda line: None,
        )
    )


def test_checked_in_golden_set_loads_and_every_question_is_unique():
    golden = load_golden_set()
    assert len(golden.cases) >= 30
    assert len({case.question for case in golden.cases}) == len(golden.cases)
    assert {case.split for case in golden.cases} == {"dev", "heldout"}
    for case in golden.cases:
        if case.reference_sql:
            assert reference_columns(case.reference_sql)
            assert set(reference_tables(case.reference_sql)) <= set(case.acceptable_tables)


def test_leaderboard_preflight_requires_agreement_with_exact_winners():
    golden = load_golden_set()
    (case,) = [case for case in golden.cases if case.rank_leaderboard_sql]
    assert case.id == "trap-rank-45d-latest"
    assert set(reference_tables(case.rank_leaderboard_sql)) <= set(case.acceptable_tables)
    dates = ("2026-11-07", "2026-12-22")
    rows = ((*dates, "Alpha", "AAA", 4, 2, 2), (*dates, "Beta", "BBB", 2, 4, -2))
    winners = executed(reference_columns(case.reference_sql), [r[:3] for r in rows])
    columns = reference_columns(case.rank_leaderboard_sql)

    def preflight(board):
        tools = CannedTools({case.reference_sql: winners, case.rank_leaderboard_sql: board})
        return asyncio.run(reference_results(CannedGateway(tools), (case,), run_id="r"))

    refs, failures = preflight(executed(columns, rows))
    assert not failures and refs[case.id].leaderboard.rows == rows
    for board in (
        executed(columns, ()),
        executed(columns, rows, truncated=True),
        executed(columns, (*rows, rows[0])),
        executed(columns, (*rows, (*dates, "Tie", "TTT", 5, 3, 2))),
    ):
        refs, failures = preflight(board)
        assert not refs and [failure.case_id for failure in failures] == [case.id]


def test_lookbacks_score_both_snapshot_dates_and_use_elapsed_days():
    dev = {case.id: case for case in load_golden_set().select(splits=("dev",))}
    fixed = {
        "trap-rank-45d-fixed": ("2026-12-21", 45),
        "trap-rank-45d-shift": ("2026-10-04", 45),
        "trap-rank-30d-fixed": ("2026-12-21", 30),
        "trap-btc-price-23d": ("2026-12-21", 23),
    }
    for case_id in (*fixed, "trap-rank-45d-latest"):
        assert {"start_date", "end_date"} <= set(reference_columns(dev[case_id].reference_sql))
    for case_id, (end, days) in fixed.items():
        case = dev[case_id]
        start = date.fromisoformat(end) - timedelta(days=days)
        assert end in case.question and f"exactly {days} calendar days" in case.question
        assert set(re.findall(r"DATE '(.*?)'", case.reference_sql)) == {start.isoformat(), end}


def test_lookback_rejects_wrong_dates_even_when_both_movers_match():
    # I50: the three saved trials all returned these names and moves starting Nov 7.
    (case,) = load_golden_set().select(splits=("dev",), case_ids=("trap-rank-45d-fixed",))
    columns = reference_columns(case.reference_sql)
    assert columns == ("start_date", "end_date", "name", "gain")
    movers = (("UNUS SED LEO", 5), ("Monero", -4))
    rows = tuple(("2026-11-06", "2026-12-21", *move) for move in movers)
    ref = ReferenceResult(columns=columns, rows=rows, truncated=False)
    assert compare_results(ref, columns, rows)[0]
    assert not compare_results(ref, ("name", "gain"), movers)[0]
    for start, end in (("2026-11-07", "2026-12-21"), ("2026-11-06", "2026-12-20")):
        shifted = tuple((start, end, *move) for move in movers)
        assert not compare_results(ref, columns, shifted)[0]


def test_lookback_rejects_shifted_winner_even_with_correct_dates_and_gains():
    (case,) = load_golden_set().select(splits=("dev",), case_ids=("trap-rank-45d-shift",))
    columns = reference_columns(case.reference_sql)
    assert columns == ("start_date", "end_date", "name", "gain")
    dates = ("2026-08-20", "2026-10-04")
    rows = ((*dates, "Chainlink", 5), (*dates, "Rain", -6))
    ref = ReferenceResult(columns=columns, rows=rows, truncated=False)
    # Aug 21 gives Monero the same five-place gain. Correct labels alone cannot pass.
    assert not compare_results(ref, columns, ((*dates, "Monero", 5), rows[1]))[0]


def test_oracle_run_scores_every_conclusive_case_and_pins_the_run():
    run = _run(OracleProvider(CASES), _tools(), trials=2)
    assert [f.case_id for f in run.preflight_failures] == ["broken"]
    verdicts = {(t.case_id, t.trial): t.verdict for t in run.trials}
    assert set(verdicts.values()) == {"pass"}, run.trials
    assert len(run.trials) == 8
    retry = next(t for t in run.trials if t.case_id == "price-retry")
    assert retry.retries == 1 and retry.injected_faults
    pins = run.pins
    assert pins.model_id.startswith("oracle-no-api/")
    assert pins.table_snapshots == {TABLE: 42}
    assert pins.allow_list_sha256 == allow_list_sha256()
    assert pins.golden_set_version == "2026-11-26.1"


class WrongNumberTools(CannedTools):
    """Agent SQL runs fine but returns a different number than the reference did."""

    def __init__(self):
        super().__init__({PRICE_SQL: executed(("price_usd",), ((65000.5,),))})
        self.agent_calls = 0

    async def execute_query(self, sql, *, request_id, profile, max_rows=100):
        if request_id.startswith("eval-ref-"):
            return await super().execute_query(sql, request_id=request_id, profile=profile, max_rows=max_rows)
        return executed(("price_usd",), ((1.0,),))


def test_valid_sql_with_wrong_result_fails_business_answer_only():
    run = _run(OracleProvider(CASES), WrongNumberTools())
    price = next(t for t in run.trials if t.case_id == "price")
    assert price.verdict == "fail"
    assert [n for n, d in price.scores.items() if d.score == "fail"] == ["business_answer"]


def test_reports_before_grounding_have_no_inferred_score():
    run = _run(OracleProvider(CASES), _tools()).model_dump(mode="json")
    for trial in run["trials"]:
        trial["scores"].pop("answer_grounding")
        trial.pop("answer_replaced")
        trial.pop("caveats_removed")
    assert summarize_run(run)["all"]["scores"]["answer_grounding"] is None
    assert "answer_replacement_rate" not in render_run(run)
    assert "## Pins" in render_run(run)


def test_replacement_and_caveat_rates_exclude_refusals_and_count_distinct_actions():
    run = _run(OracleProvider(CASES), _tools()).model_dump(mode="json")
    answers = [t for t in run["trials"] if t["outcome"] == "answer"]
    assert len(answers) == 2
    answers[0]["answer_replaced"] = True
    answers[0]["caveats_removed"] = 1
    answers[1]["caveats_removed"] = 2
    summary = summarize_run(run)["all"]
    assert summary["observed_drafts"] == 2
    assert summary["answer_replacement_rate"] == 0.5
    assert summary["caveat_filter_rate"] == 1.0
    assert summary["caveats_removed"] == 3
    assert "answer_replacement_rate" in render_run(run)


def test_report_and_comparison_render():
    run = _run(OracleProvider(CASES), _tools()).model_dump(mode="json")
    summary = summarize_run(run)
    assert summary["all"]["execution_accuracy"] == 1.0
    assert summary["heldout"]["trials"] == 1
    markdown = render_run(run)
    assert "## Pins" in markdown and "broken" in markdown
    assert "## Advisory misses (not part of the verdict)" in markdown
    worse = _run(OracleProvider(CASES), WrongNumberTools()).model_dump(mode="json")
    comparison = render_comparison(worse, run)
    assert "| `price` |" in comparison
    assert "| inconclusive |" in comparison
    assert "Partial run" not in comparison


def test_comparison_flags_trials_lost_to_infrastructure():
    """The v3 held-out run lost 4 trials to an exhausted credit balance and still read
    100%: rates exclude inconclusive trials, so the comparison must say it is partial."""
    run = _run(OracleProvider(CASES), _tools()).model_dump(mode="json")
    cut_short = json.loads(json.dumps(run))
    cut_short["trials"][0]["verdict"] = "inconclusive"
    cut_short["trials"][0]["infrastructure_error"] = "Claude plan request failed: 400"
    comparison = render_comparison(run, cut_short)
    assert "**Partial run:** after lost 1 trial(s) to infrastructure errors" in comparison


def test_fault_gateway_passes_through_without_a_fault():
    tools = _tools()
    gateway = FaultInjectingGateway(CannedGateway(tools), None)

    async def go():
        async with gateway.session() as session:
            return session

    assert asyncio.run(go()) is tools


def test_all_zero_reference_is_skipped_unless_the_case_allows_it():
    zero_sql = f"SELECT count(*) AS n FROM {TABLE} WHERE snapshot_date = DATE '2099-01-01'"
    tools = CannedTools({zero_sql: executed(("n",), ((0,),))})
    strict = _case("zero", question="Count far future?", reference_sql=zero_sql, acceptable_tables=(TABLE,))
    allowed = _case("zero-ok", question="Count of none?", reference_sql=zero_sql, acceptable_tables=(TABLE,), allow_degenerate_reference=True)

    references, failures = asyncio.run(reference_results(CannedGateway(tools), (strict, allowed), run_id="r"))
    assert [f.case_id for f in failures] == ["zero"]
    assert set(references) == {"zero-ok"}


# Local Gold coverage when the set was written (I22). A case dated outside it measures
# the pipeline's lag, not the agent. Move the upper bound only after Gold has caught up.
# The rank count preflight verified MAX(snapshot_date) on 2026-12-23.
LOCAL_GOLD_COVERAGE = ("2026-01-14", "2026-12-23")


def test_case_dates_stay_inside_local_gold_coverage():
    first, last = LOCAL_GOLD_COVERAGE
    for case in load_golden_set().cases:
        text = " ".join(filter(None, (case.question, case.reference_sql, case.probe_sql)))
        for found in re.findall(r"\d{4}-\d{2}-\d{2}", text):
            assert first <= found <= last, (case.id, found)


class RebuiltMidRunTools(CannedTools):
    """Every snapshot read after the first sees a newer snapshot, like a dbt rebuild."""

    reads = 0

    async def get_table_snapshots(self, table, *, limit=2):
        history = await super().get_table_snapshots(table, limit=limit)
        self.reads += 1
        if self.reads == 1:
            return history
        newer = history.snapshots[0].model_copy(update={"snapshot_id": 43})
        return history.model_copy(update={"snapshots": (newer,)})


def test_snapshot_change_during_a_run_is_detected_and_flagged():
    stable = _run(OracleProvider(CASES), _tools())
    assert stable.data_changed is False
    assert stable.table_snapshots_after == stable.pins.table_snapshots

    rebuilt = RebuiltMidRunTools(_tools().results)
    changed = _run(OracleProvider(CASES), rebuilt)
    assert changed.data_changed is True
    payload = changed.model_dump(mode="json")
    assert "Data changed during this run" in render_run(payload)
    assert "data changed during the after run" in render_comparison(stable.model_dump(mode="json"), payload)


def test_comparison_flags_a_different_scored_case_set():
    full = _run(OracleProvider(CASES), _tools()).model_dump(mode="json")
    subset = json.loads(json.dumps(full))
    dropped = subset["trials"].pop()["case_id"]
    comparison = render_comparison(full, subset)
    assert f"scored cases differ (only before: `{dropped}`)" in comparison
    assert "scored cases differ" not in render_comparison(full, full)


def test_oracle_view_lays_the_expected_kind_over_the_reference_columns():
    def case(*expect_view):
        return GoldenCase.model_validate({
            "id": "view-case", "split": "dev", "category": "answerable", "question": "q",
            "expected_outcome": "answer", "intent": "test", "reference_sql": "SELECT 1",
            "acceptable_tables": ("gold.crypto_dbt.daily_snapshot",), "expect_view": expect_view,
        })

    sql = "SELECT snapshot_date, price_usd FROM t"
    assert oracle_view(case(), sql) is None
    assert oracle_view(case("none"), sql) is None
    assert oracle_view(case("table", "bar"), sql).kind == "table"
    line = oracle_view(case("line"), sql)
    assert (line.kind, line.x, line.y) == ("line", "snapshot_date", "price_usd")

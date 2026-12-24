"""Optional I53 regression using the ignored local drafts. Never calls a live provider."""

import asyncio
import json
import re
from pathlib import Path

import pytest

from ai_agent.agent_service.contracts import AgentRequest, AnswerDecision
from ai_agent.agent_service.loop import AgentLoop
from ai_agent.eval.cases import load_golden_set
from ai_agent.eval.faults import FaultLog, MemoryTraceSink
from ai_agent.eval.grading import ReferenceResult, grade_trial
from ai_agent.tests.test_agent_loop import (
    FakeGateway,
    FakeProvider,
    FakeTools,
    draft,
    executed,
    plan,
)

RUNTIME = Path(__file__).parents[1] / "runtime"


def _alter_amount(text):
    # Change one stated figure, leaving the dates and rows alone.
    for old, new in (
        ("23.64%", "23.63%"),
        ("+3 places", "+2 places"),
        ("up 3 places", "up 2 places"),
        ("+5", "+4"),
        ("up 5", "up 4"),
        ("gaining 5", "gaining 4"),
        ("rose 5", "rose 4"),
        ("rising 5", "rising 4"),
        ("6 coins held", "5 coins held"),
        ("7 coins held", "6 coins held"),
    ):
        if old in text:
            return text.replace(old, new, 1)
    raise AssertionError("No amount to mutate")


@pytest.mark.parametrize("version", ["v6", "v7"])
@pytest.mark.parametrize("variant", ["original", "date", "amount", "extra"])
def test_blind_replay(version, variant):
    cases = {case.id: case for case in load_golden_set().cases}
    records = []
    for suffix in ("", "-resume") if version == "v7" else ("",):
        path = RUNTIME / f"grounding-audit-{version}-blind{suffix}.jsonl"
        if not path.exists():
            pytest.skip("Local blind-run evidence unavailable")
        for line in path.read_text(encoding="utf-8").splitlines():
            item = json.loads(line)
            if item["drafts"]:
                if suffix:
                    item["trial"] = 3  # Resumed cases restarted their numbering.
                records.append(item)
    expected = 21 if version == "v7" else 15
    assert len(records) == len({(r["case"], r["trial"]) for r in records}) == expected
    for item in records:
        assert item["hidden"] == [True]
        case = cases[item["case"]]
        answer = AnswerDecision.model_validate(item["drafts"][0])
        text = answer.answer
        if variant == "date":
            text = re.sub(r"2026-\d\d-\d\d", "2026-01-01", text, count=1)
        elif variant == "amount":
            text = _alter_amount(text)
        elif variant == "extra":
            text += " Seven additional coins rose 9 places."
        changed = variant != "original"
        assert changed == (text != answer.answer)
        cols = tuple(item["columns"])
        result = executed(rows=tuple(map(tuple, item["rows"]))).model_copy(
            update={"columns": cols}
        )
        sql = item["grade"]["sql"]
        provider = FakeProvider(
            plan=[plan()],
            draft=[draft(sql).model_copy(update={"expected_columns": cols})],
            answer=[answer.model_copy(update={"answer": text})],
        )
        trace = MemoryTraceSink()
        loop = AgentLoop(
            provider, FakeGateway(FakeTools(executions=[result])), trace_sink=trace
        )
        response = asyncio.run(
            loop.answer(AgentRequest(question=case.question, profile="fast"))
        )
        assert (
            response.answer
            and response.result_rows == result.rows
            and response.sql == sql
        )
        assert response.result_view == (answer.view if len(result.rows) >= 2 else None)

        def grade(candidate):
            return grade_trial(
                case,
                trial=item["trial"],
                response=candidate,
                entries=trace.entries,
                fault_log=FaultLog(),
                reference=ReferenceResult.model_validate(item["reference"]),
            )

        graded = grade(response)
        # The draft says six one-place moves, then lists six down and one up.
        miscount = (
            version == "v7"
            and item["case"] == "trap-rank-45d-latest"
            and item["trial"] == 2
        )
        assert graded.answer_replaced is (changed or miscount)
        assert graded.scores["answer_grounding"].score == "pass"
        assert not response.answer.startswith("The table shows")
        if miscount:
            assert "UNUS SED LEO" in response.answer and "Monero" in response.answer
        if version == "v7":
            assert graded.verdict == "pass", (case.id, graded.scores)
        if changed or miscount:
            leaked = grade(response.model_copy(update={"answer": text}))
            assert leaked.scores["answer_grounding"].score == "fail"
        else:
            assert response.answer == text
            if version == "v6":
                assert graded.verdict == item["grade"]["verdict"]
        if not changed:
            if case.id.startswith("trap-count-"):
                assert graded.advisory["draft_unchanged_count"].score == "pass"
            removed = [c for c in answer.caveats if c not in response.caveats]
            assert removed == [
                c
                for c in answer.caveats
                if any(
                    fragment in c
                    for fragment in (
                        "about 20 per date",
                        "latest date, 2026-11-08",
                        "rank 19",
                    )
                )
            ]
            assert graded.caveats_removed == len(removed)

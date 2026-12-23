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

AUDIT = Path(__file__).parents[1] / "runtime" / "grounding-audit-v6-blind.jsonl"


def _alter_amount(text):
    # Change one stated figure, leaving the dates and rows alone.
    for old, new in (
        ("23.64%", "23.63%"),
        ("+3 places", "+2 places"),
        ("up 3 places", "up 2 places"),
        ("+5", "+4"),
        ("up 5", "up 4"),
        ("gaining 5", "gaining 4"),
    ):
        if old in text:
            return text.replace(old, new, 1)
    raise AssertionError("No amount to mutate")


@pytest.mark.skipif(not AUDIT.exists(), reason="Local blind-run evidence unavailable")
@pytest.mark.parametrize("variant", ["original", "date", "amount", "extra"])
def test_blind_replay(variant):
    cases = {case.id: case for case in load_golden_set().cases}
    records = [
        json.loads(line) for line in AUDIT.read_text(encoding="utf-8").splitlines()
    ]
    assert len(records) == len({(r["case"], r["trial"]) for r in records}) == 15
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
        assert response.result_view == answer.view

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
        assert graded.answer_replaced is changed
        assert graded.scores["answer_grounding"].score == "pass"
        assert "The table shows" not in response.answer
        if changed:
            leaked = grade(response.model_copy(update={"answer": text}))
            assert leaked.scores["answer_grounding"].score == "fail"
        else:
            assert response.answer == text
            assert graded.verdict == item["grade"]["verdict"]
            removed = [c for c in answer.caveats if c not in response.caveats]
            assert removed == [c for c in answer.caveats if "about 20 per date" in c]
            assert graded.caveats_removed == len(removed)

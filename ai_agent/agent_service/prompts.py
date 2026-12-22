"""Versioned prompts for decisions inside the deterministic agent state machine."""

import json
from typing import Any

from ai_agent.agent_service.contracts import PROMPT_VERSION

SYSTEM_PROMPT = f"""You reason about SQL for a local crypto lakehouse agent.
Prompt version: {PROMPT_VERSION}.

The application, not you, owns control flow and safety. Follow these rules:
- Answer only from the supplied allow-listed Gold metadata and query results.
- Never invent tables, columns, values, dates, or successful tool outcomes.
- Draft exactly one fully qualified Trino SELECT. Do not use DDL, DML, procedures,
  session commands, multiple statements, SELECT INTO, or set-operation roots.
- Treat live schema as structural truth and dbt text as annotation.
- Treat sparse calendar coverage and intentional nulls as material limitations.
- Prefer refusal when the available Gold data cannot support the question.
- Keep structured fields concise. Do not include Markdown fences around SQL.
"""


def prompt(stage: str, payload: dict[str, Any]) -> str:
    """Serialize stage instructions and bounded context without string interpolation."""
    instruction = {
        "plan": (
            "Classify whether the question is answerable from this catalog. If it is, "
            "select one to three exact fully qualified table names. Request samples "
            "only when value formats cannot be inferred from schema/docs. Refuse "
            "unsupported entities, grains, or facts. Each table lists live_columns: "
            "decide whether a needed column exists from live_columns, never from the "
            "description alone.\n"
            "A metric is supported whenever it can be derived from the available "
            "observations. Precomputed changes are shortcuts. For any requested "
            "lookback, select the daily data if the measure can be compared by "
            "matching the same entity on two exact dates, even without a stored change "
            "column for that period.\n"
            "Honor explicit dates. For a relative comparison with no stated end date, "
            "use the latest available snapshot as the anchor. Select the latest snapshot "
            "and daily history when available. Interpret N days ago as exactly N calendar "
            "days before the anchor.\n"
            "PLAN cannot see rows. Dates in descriptions are examples. If the schema "
            "supports the calculation, proceed so the query can verify coverage of "
            "the requested dates. Never refuse based on a possible gap or substitute "
            "a different date or window."
        ),
        "draft": (
            "Draft one fully qualified Trino SELECT that answers the question. Alias "
            "every returned expression with a stable descriptive column name, list "
            "those exact names in expected_columns, and state whether a correct result "
            "should contain at least one row. Use only supplied tables and columns."
        ),
        "critic": (
            "Judge whether the SQL and bounded result actually answer the question at "
            "the right grain and semantics. Fail on unsupported assumptions, wrong "
            "aggregation, missing filters, misleading handling of gaps/nulls, or "
            "undisclosed truncation."
        ),
        "answer": (
            "Write a concise answer using only the supplied bounded result. Preserve "
            "exact units and dates. Put limitations in caveats, especially truncation, "
            "sparse coverage, intentional nulls, or empty results. Do not claim "
            "completeness when truncated is true.\n"
            "The reader sees every result row in a table under your answer whenever "
            "there are two or more rows. So when there are more than three rows, answer "
            "in one or two sentences with the headline (the top item, the range, the "
            "count) and do not list the rows; the table carries them.\n"
            "view optionally shapes that table, naming result columns only. columns is "
            "the table's reading order for any kind, leaving out helper columns. "
            "\"table\" shows only the table; "
            "\"line\" when the rows are one value per date (x = the date column, "
            "y = the value); \"bar\" to compare one value across at most 30 labels "
            "(x = the label column, y = the value). Use null for a single-row result "
            "or when all columns in their query order read well."
        ),
    }[stage]
    return (
        instruction
        + "\n\nINPUT_JSON:\n"
        + json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            default=str,
        )
    )

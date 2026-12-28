"""Versioned prompts for decisions inside the deterministic agent state machine."""

import json
from typing import Any

from ai_agent.agent_service.contracts import PROMPT_VERSION

# Gold has no asset type. This is the reviewed list Market uses in ui/market-data.js; a test
# keeps the two the same (D094).
STABLECOIN_IDS = ("tether", "usd-coin", "usds", "ethena-usde", "multi-collateral-dai")

SYSTEM_PROMPT = f"""You reason about SQL for a local crypto lakehouse agent.
Prompt version: {PROMPT_VERSION}.

The application, not you, owns control flow and safety. Follow these rules:
- Answer only from the supplied allow-listed Gold metadata and query results.
- Never invent tables, columns, values, dates, or successful tool outcomes.
- Draft exactly one fully qualified Trino SELECT. Do not use DDL, DML, procedures,
  session commands, multiple statements, SELECT INTO, or set-operation roots.
- Treat live schema as structural truth and dbt text as annotation.
- Stablecoins are exactly these coin_id values: {", ".join(STABLECOIN_IDS)}. This reviewed
  list is supported evidence. Never add coins to it.
- "The market" means the tracked coins on that date, about 20, never all of crypto.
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
            "should contain at least one row. Use only supplied tables and columns.\n"
            "A price gain, loss or comparison over a period means the change between the "
            "two ends of that period, not the largest single-day move. Match each coin's "
            "price on the last date with its price exactly N days before: 7 for a week, "
            "30 for \"lately\" or \"recently\" with no period given. Return name, symbol, "
            "start_date, end_date, start_price_usd, end_price_usd and "
            "window_price_change_pct under exactly those names, one row per coin. "
            "This does not apply to daily prices, one-day moves, ranks or volumes.\n"
            "For one-day gains or drops, return snapshot_date, name, symbol, "
            "prev_price_usd, price_usd and price_change_pct under exactly those names.\n"
            "For the stablecoin share of the market over time, use daily_snapshot and "
            "return only snapshot_date and stablecoin_share_pct, one row per date: 100 * "
            "the stablecoins' summed market_cap_usd / all coins' summed market_cap_usd."
        ),
        "critic": (
            "Judge whether the SQL and bounded result actually answer the question at "
            "the right grain and semantics. Fail on unsupported assumptions, wrong "
            "aggregation, missing filters, misleading handling of gaps/nulls, or "
            "undisclosed truncation."
        ),
        "answer": (
            "Use verified_summary for numerical answers. You may rephrase rank moves "
            "and price comparisons using the exact dates, names, directions and "
            "changes in the rows. Include all tied winners. Never invent figures. "
            "For a qualitative question you may instead give a concise headline "
            "supported by the rows without any numbers, even spelled out. "
            "Describe limitations such as gaps and intentional nulls in caveats "
            "and mention coverage of both dates when relevant. Avoid estimates. "
            "The app discloses truncation. Do not imply completeness "
            "when truncated. The reader sees a table for two or more rows.\n"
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

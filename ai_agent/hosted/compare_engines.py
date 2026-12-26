"""Run every saved query on Trino and on a DuckDB copy of the same tables.

Needs the local warehouse and an export of exactly what it holds now. Read-only, and it
never calls the model. See docs/runbook.md, "Compare DuckDB with Trino".
"""

import argparse
import json
import math
from collections import Counter
from collections.abc import Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any

from sqlglot import parse_one

from ai_agent.agent_service.views import (
    WINDOW_DAYS,
    coin_trend_sql,
    latest_sql,
    market_trend_sql,
    window_change_sql,
)
from ai_agent.hosted.duckdb_engine import DuckDbCappedRunner
from ai_agent.hosted.tools import open_run
from ai_agent.mcp_server.query_executor import RunnerFailure, TrinoCappedRunner

ROOT = Path(__file__).resolve().parents[1]
LIMITS = {"fetch_rows": 1000, "timeout_seconds": 30, "max_scan_bytes": 10**9}


def saved_queries() -> list[str]:
    """Every distinct query the agent or the evaluation set has used."""
    found: dict[str, None] = {}

    def collect(value: Any) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                if key in ("sql", "reference_sql") and isinstance(item, str):
                    found.setdefault(item.strip())
                collect(item)
        elif isinstance(value, list):
            for item in value:
                collect(item)

    files = [
        *sorted((ROOT / "eval/reports").glob("*.json")),
        *sorted((ROOT / "eval/cases").glob("*.json")),
        ROOT / "public/ask-recordings.json",
    ]
    for path in files:
        collect(json.loads(path.read_text(encoding="utf-8")))
    return [sql for sql in found if sql]


def market_queries(coins: Sequence[str]) -> list[str]:
    windows = [days for days in WINDOW_DAYS if days > 1]
    return [
        latest_sql(),
        *(window_change_sql(days) for days in windows),
        *(market_trend_sql(days) for days in windows),
        *(coin_trend_sql(coin, days) for coin in coins for days in WINDOW_DAYS),
    ]


def _same_value(left: Any, right: Any) -> bool:
    if isinstance(left, list | tuple) and isinstance(right, list | tuple):
        return len(left) == len(right) and all(map(_same_value, left, right))
    numbers = (int, float, Decimal)
    if isinstance(left, bool) or isinstance(right, bool):
        return left is right
    if isinstance(left, numbers) and isinstance(right, numbers):
        return math.isclose(float(left), float(right), rel_tol=1e-9, abs_tol=1e-12)
    # A date and a midnight timestamp are equal to a person but print differently.
    return type(left) is type(right) and left == right


def _sort_key(row: Sequence[Any]) -> tuple[str, ...]:
    return tuple(
        f"{float(value):.6g}"
        if isinstance(value, int | float | Decimal) and not isinstance(value, bool)
        else f"{type(value).__name__}:{value}"
        for value in row
    )


def same_rows(left: Sequence, right: Sequence, ordered: bool) -> bool:
    if len(left) != len(right):
        return False
    if not ordered:
        left, right = sorted(left, key=_sort_key), sorted(right, key=_sort_key)
    return all(_same_value(tuple(a), tuple(b)) for a, b in zip(left, right, strict=True))


def _attempt(runner: Any, sql: str) -> tuple[Sequence | None, str]:
    try:
        return runner.execute(sql, **LIMITS).rows, ""
    except RunnerFailure as exc:
        return None, exc.message.splitlines()[0]


def compare(trino: Any, duck: Any, sql: str) -> tuple[str, str]:
    """Return a verdict and, when the engines disagree, the first detail."""
    left, trino_error = _attempt(trino, sql)
    right, duck_error = _attempt(duck, sql)
    if left is None or right is None:
        if left is None and right is None:
            return "both reject", trino_error
        return ("only Trino runs", duck_error) if right is None else (
            "only DuckDB runs",
            trino_error,
        )
    ordered = parse_one(sql, read="trino").args.get("order") is not None
    if same_rows(left, right, ordered):
        return "same", ""
    if ordered and same_rows(left, right, False):
        return "same rows, tied order", ""
    for a, b in zip(
        sorted(left, key=_sort_key), sorted(right, key=_sort_key), strict=False
    ):
        if not _same_value(tuple(a), tuple(b)):
            return "DIFFERENT", f"Trino {a} / DuckDB {b}"
    return "DIFFERENT", f"Trino {len(left)} rows / DuckDB {len(right)} rows"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gold", type=Path, help="folder holding latest.json")
    args = parser.parse_args()
    run = open_run(args.gold)
    trino, duck = TrinoCappedRunner.from_env(), DuckDbCappedRunner(run.connection)

    for table in sorted(run.allow_list.tables):
        sql = f"SELECT count(*), max(snapshot_date) FROM {table}"
        ours = [runner.execute(sql, **LIMITS).rows for runner in (trino, duck)]
        if ours[0] != ours[1]:
            raise SystemExit(f"{table} differs ({ours}). Export Gold again first.")

    coins = duck.execute(
        "SELECT coin_id FROM gold.crypto_dbt.latest_market_snapshot", **LIMITS
    ).rows
    queries = saved_queries() + market_queries([row[0] for row in coins])
    # One at a time: Trino gives the restricted agent user a very short queue.
    results = [compare(trino, duck, sql) for sql in queries]
    print(f"Export {run.run}, data through {run.latest_date}, {len(queries)} queries")
    for verdict, count in Counter(verdict for verdict, _ in results).most_common():
        print(f"  {count:4} {verdict}")
    for sql, (verdict, detail) in zip(queries, results, strict=True):
        if verdict not in ("same", "same rows, tied order"):
            print(f"\n[{verdict}] {detail}\n{sql}")


if __name__ == "__main__":
    main()

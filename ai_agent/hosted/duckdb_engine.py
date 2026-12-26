"""Run validated Trino SQL on an in-memory Gold export, within time and memory limits.

Callers validate first (`mcp_server.sql_validator`). Nothing here decides which tables a
query may read; it translates, runs and stops.
"""

import math
from threading import Timer
from time import perf_counter
from typing import Any
from uuid import uuid4

import duckdb
import sqlglot

from ai_agent.mcp_server.query_executor import RunnerFailure, RunnerResult
from ai_agent.mcp_server.trino_metadata import QueryResult

HOSTED_TIMEOUT_SECONDS = 5.0
HOSTED_SETTINGS = {
    # Trino divides whole numbers into whole numbers; DuckDB does not unless told to.
    "integer_division": "true",
    # An empty value instead of a failed query when, say, a change starts from zero.
    "error_on_division_by_zero": "false",
    "memory_limit": "'512MB'",
    "threads": "2",
}


def to_duckdb(sql: str) -> str:
    """Translate one Trino statement."""
    return sqlglot.transpile(sql, read="trino", write="duckdb")[0]


def _json_safe(value: Any) -> Any:
    """JSON has no infinity or NaN, so they become empty values."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, list | tuple):
        return [_json_safe(item) for item in value]
    if isinstance(value, dict):
        return {key: _json_safe(item) for key, item in value.items()}
    return value


class DuckDbCappedRunner:
    """The `execute_query` runner. Each statement gets its own cursor and a timer."""

    def __init__(self, connection: duckdb.DuckDBPyConnection) -> None:
        self._connection = connection

    def execute(
        self,
        sql: str,
        *,
        fetch_rows: int | None,
        timeout_seconds: float,
        max_scan_bytes: int,
    ) -> RunnerResult:
        # max_scan_bytes is unused: DuckDB does not report it, and the whole export is
        # far smaller than the limit. Time and memory are the limits that matter here.
        query_id = f"duckdb-{uuid4().hex[:12]}"
        started = perf_counter()

        def failure(kind: str, message: str) -> RunnerFailure:
            return RunnerFailure(
                kind,
                message,
                query_id=query_id,
                elapsed_ms=int((perf_counter() - started) * 1000),
            )

        cursor = self._connection.cursor()
        timer = Timer(timeout_seconds, cursor.interrupt)
        timer.daemon = True
        timer.start()
        try:
            cursor.execute(to_duckdb(sql))
            rows = (
                cursor.fetchall()
                if fetch_rows is None
                else cursor.fetchmany(fetch_rows)
            )
            columns = tuple(item[0] for item in cursor.description or ())
        except duckdb.InterruptException as exc:
            raise failure(
                "timeout", f"The query exceeded the {timeout_seconds:g} second limit."
            ) from exc
        except (duckdb.Error, sqlglot.errors.SqlglotError) as exc:
            raise failure("engine", str(exc)) from exc
        finally:
            timer.cancel()
            cursor.close()
        return RunnerResult(
            columns=columns,
            rows=tuple(tuple(_json_safe(value) for value in row) for row in rows),
            query_id=query_id,
            rows_read=0,
            bytes_read=0,
            elapsed_ms=int((perf_counter() - started) * 1000),
        )


class DuckDbRunner:
    """The simpler runner used for samples, under the same time limit."""

    def __init__(self, connection: duckdb.DuckDBPyConnection) -> None:
        self._runner = DuckDbCappedRunner(connection)

    def execute(self, sql: str) -> QueryResult:
        result = self._runner.execute(
            sql,
            fetch_rows=None,
            timeout_seconds=HOSTED_TIMEOUT_SECONDS,
            max_scan_bytes=0,
        )
        return QueryResult(columns=result.columns, rows=result.rows)

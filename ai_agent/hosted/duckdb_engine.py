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
from sqlglot import exp
from sqlglot.errors import SqlglotError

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


# DuckDB builds a list or a padded text in one step that ignores the timer and the memory
# limit, so their size is capped before it starts.
MAX_SEQUENCE = 10_000
MAX_PADDING = 200
_BUILDERS = (exp.GenerateSeries, exp.Repeat, exp.Pad)
# DuckDB's own list builders. Trino has none of these.
_UNAVAILABLE = {"range", "list_resize", "array_resize"}

_DATE_UNITS = {"DAY", "WEEK", "MONTH", "QUARTER", "YEAR"}


def to_duckdb(sql: str) -> str:
    """Translate one Trino statement, including what sqlglot leaves subtly different.

    `python -m ai_agent.hosted.compare_engines` checks the result against Trino.
    """
    tree = sqlglot.parse_one(sql, read="trino").transform(_use_duckdb_function)
    _cap_built_values(tree)
    # Innermost first, so a wrapped expression can sit inside another one.
    for node in reversed(list(tree.find_all(*_DATE_MATH))):
        if _stays_a_date(node):
            wrapped = exp.Cast(this=exp.null(), to=exp.DataType.build("date"))
            node.replace(wrapped)
            wrapped.set("this", node)
    return tree.sql(dialect="duckdb")


def _cap_built_values(tree: exp.Expression) -> None:
    for call in tree.find_all(exp.Anonymous):
        if call.name.lower() in _UNAVAILABLE:
            raise SqlglotError(f"{call.name}() isn't available.")
    for node in list(tree.find_all(*_BUILDERS)):
        if node.find_ancestor(exp.Lambda, *_BUILDERS):
            raise SqlglotError("sequence, repeat and padding can't be nested.")
        if isinstance(node, exp.GenerateSeries):
            start, end, step = node.args["start"], node.args["end"], node.args.get("step")
            if isinstance(step, exp.Interval):
                unit = step.args.get("unit")
                if unit is None or unit.name.upper() not in _DATE_UNITS or not step.name.isdigit():
                    raise SqlglotError("A date sequence needs a step of whole days or longer.")
                size = exp.func("date_diff", exp.Literal.string("day"), start.copy(), end.copy(), dialect="duckdb")
            else:
                size = exp.paren(end.copy()) - exp.paren(start.copy())
            _cap(node, "end", exp.func("abs", size), MAX_SEQUENCE, "A sequence")
        else:
            key = "times" if isinstance(node, exp.Repeat) else "expression"
            _cap(node, key, node.args[key].copy(), MAX_PADDING, "Repeated or padded text")


def _cap(node: exp.Expression, key: str, size: exp.Expression, limit: int, what: str) -> None:
    """Fail when the statement runs if the size is over the limit, whatever computes it."""
    message = exp.Literal.string(f"{what} can have at most {limit} items.")
    checked = exp.case().when(size > limit, exp.func("error", message))
    node.set(key, checked.else_(node.args[key].copy()))


def _use_duckdb_function(node: exp.Expression) -> exp.Expression:
    """Replace functions DuckDB accepts but answers differently."""
    if isinstance(node, exp.Extract) and node.name.upper() in {"DOW", "DAY_OF_WEEK"}:
        # Sunday is 7 in Trino and 0 in DuckDB.
        return exp.Extract(this=exp.var("ISODOW"), expression=node.expression)
    if isinstance(node, exp.Format):
        # Trino's patterns are printf-style; DuckDB's format() expects {}.
        return exp.func("printf", node.this, *node.expressions)
    if isinstance(node, exp.ApproxQuantile) and not node.args.get("weight"):
        return exp.func("quantile_cont", node.this, node.args["quantile"])
    return node


_DATE_MATH = (exp.DateAdd, exp.DateSub, exp.DateTrunc, exp.TimestampTrunc, exp.Add, exp.Sub)


def _stays_a_date(node: exp.Expression) -> bool:
    """True for whole-day arithmetic on a date.

    Trino keeps those as dates; DuckDB returns timestamps, which would print as
    "2026-12-17 00:00:00". Gold has no timestamp columns, so only an explicit timestamp
    in the query itself needs to stay one.
    """
    if isinstance(node, exp.Add | exp.Sub):
        interval = next(
            (side for side in (node.left, node.right) if isinstance(side, exp.Interval)),
            None,
        )
        unit = interval and interval.args.get("unit")
    else:
        unit = node.args.get("unit")
    if unit is None or unit.name.upper() not in _DATE_UNITS:
        return False
    return not any(
        isinstance(part, exp.CurrentTimestamp | exp.Localtimestamp)
        or (isinstance(part, exp.Cast) and part.is_type(*exp.DataType.TEMPORAL_TYPES)
            and not part.is_type("date"))
        for part in node.walk()
    )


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
        return self._run(
            "", sql, fetch_rows=fetch_rows, timeout_seconds=timeout_seconds
        )

    def explain(self, sql: str, *, timeout_seconds: float) -> str:
        """Plan the statement without running it, and return the plan text."""
        result = self._run(
            "EXPLAIN ", sql, fetch_rows=None, timeout_seconds=timeout_seconds
        )
        return "\n".join(str(row[-1]) for row in result.rows)

    def _run(
        self, prefix: str, sql: str, *, fetch_rows: int | None, timeout_seconds: float
    ) -> RunnerResult:
        query_id = f"duckdb-{uuid4().hex[:12]}"
        started = perf_counter()

        def elapsed_ms() -> int:
            return round((perf_counter() - started) * 1000)

        cursor = self._connection.cursor()
        timer = Timer(timeout_seconds, cursor.interrupt)
        timer.daemon = True
        timer.start()
        try:
            cursor.execute(prefix + to_duckdb(sql))
            rows = (
                cursor.fetchall()
                if fetch_rows is None
                else cursor.fetchmany(fetch_rows)
            )
            columns = tuple(item[0] for item in cursor.description or ())
        except duckdb.InterruptException as exc:
            raise RunnerFailure(
                "timeout",
                f"The query exceeded the {timeout_seconds:g} second limit.",
                query_id=query_id,
                elapsed_ms=elapsed_ms(),
            ) from exc
        except (duckdb.Error, SqlglotError) as exc:
            raise RunnerFailure(
                "engine", str(exc), query_id=query_id, elapsed_ms=elapsed_ms()
            ) from exc
        finally:
            timer.cancel()
            cursor.close()
        return RunnerResult(
            columns=columns,
            rows=tuple(tuple(_json_safe(value) for value in row) for row in rows),
            query_id=query_id,
            rows_read=0,
            bytes_read=0,
            elapsed_ms=elapsed_ms(),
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

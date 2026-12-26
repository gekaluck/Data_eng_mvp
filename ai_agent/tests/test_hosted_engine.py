"""Trino SQL on DuckDB: same arithmetic, bounded work, nothing outside the tables."""

from datetime import date

import duckdb
import pytest

from ai_agent.gold_reader import load_gold
from ai_agent.hosted.duckdb_engine import (
    HOSTED_SETTINGS,
    DuckDbCappedRunner,
    DuckDbRunner,
)
from ai_agent.mcp_server.query_executor import RunnerFailure

DAILY = "gold.crypto_dbt.daily_snapshot"


@pytest.fixture
def connection(export):
    db, _ = load_gold(export[0], HOSTED_SETTINGS)
    yield db
    db.close()


@pytest.fixture
def runner(connection):
    return DuckDbRunner(connection)


@pytest.fixture
def capped(connection):
    return DuckDbCappedRunner(connection)


def run_capped(capped, sql, *, fetch_rows=3, timeout_seconds=5):
    return capped.execute(
        sql, fetch_rows=fetch_rows, timeout_seconds=timeout_seconds, max_scan_bytes=1
    )


def test_load_gold_returns_the_export_record(export):
    db, record = load_gold(export[0])
    assert record["run"] == "20261224T021033Z"
    assert db.execute(f"SELECT count(*) FROM {DAILY}").fetchone() == (183,)
    db.close()


def test_limits_reach_every_cursor(connection):
    memory, threads = connection.cursor().execute(
        "SELECT current_setting('memory_limit'), current_setting('threads')"
    ).fetchone()
    assert memory == "488.2 MiB"  # 512 MB in DuckDB's binary units
    assert threads == 2


def test_integer_division_matches_trino(runner):
    result = runner.execute("SELECT 5/7 AS a, CAST(5 AS DOUBLE)/2 AS b")
    assert result.columns == ("a", "b")
    assert result.rows == ((0, 2.5),)


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("date_add('day', -7, max(snapshot_date))", date(2026, 12, 17)),
        ("max(snapshot_date) - INTERVAL '1' MONTH", date(2026, 11, 24)),
        ("date_trunc('month', max(snapshot_date))", date(2026, 12, 1)),
        ("CAST(date_add('day', -7, max(snapshot_date)) AS varchar)", "2026-12-17"),
        ("date_add('day', 1, date_trunc('month', max(snapshot_date)))", date(2026, 12, 2)),
        ("date_diff('day', min(snapshot_date), max(snapshot_date))", 60),
        ("max_by(price_usd, snapshot_date)", 10.0),
    ],
)
def test_date_arithmetic_keeps_trino_types(runner, expression, expected):
    """DuckDB turns a date plus an interval into a timestamp; Trino keeps the date."""
    value = runner.execute(f"SELECT {expression} FROM {DAILY}").rows[0][0]
    assert (type(value), value) == (type(expected), expected)


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        # 2026-12-20 is a Sunday. DuckDB numbers it 0; Trino numbers it 7.
        ("extract(dow FROM DATE '2026-12-20')", 7),
        ("extract(day_of_week FROM DATE '2026-12-20')", 7),
        ("day_of_week(DATE '2026-12-20')", 7),
        ("extract(year FROM DATE '2026-12-20')", 2026),
        # DuckDB's own format() uses {} and would return the pattern unchanged.
        ("format('%.2f', 60733.014e0)", "60733.01"),
        ("format('%s: %d', 'rank', 3)", "rank: 3"),
    ],
)
def test_functions_that_duckdb_would_quietly_answer_differently(
    runner, expression, expected
):
    assert runner.execute(f"SELECT {expression} AS a").rows == ((expected,),)


def test_a_median_is_exact(runner):
    """Both engines only estimate it, and differently, so ask DuckDB for the real one."""
    sql = "SELECT approx_percentile(x, 0.5e0) FROM (VALUES 1e0, 2e0, 10e0, 20e0) t(x)"
    assert runner.execute(sql).rows == ((6.0,),)


def test_only_the_requested_rows_are_fetched(capped):
    result = run_capped(capped, f"SELECT coin_id FROM {DAILY}")
    assert result.columns == ("coin_id",)
    assert len(result.rows) == 3
    assert result.query_id.startswith("duckdb-")


def test_a_runaway_query_is_stopped_and_the_next_one_works(capped):
    joins = " CROSS JOIN ".join(f"{DAILY} t{i}" for i in range(5))
    sql = f"SELECT sum(t0.price_usd * t4.price_usd) FROM {joins}"
    with pytest.raises(RunnerFailure) as failure:
        run_capped(capped, sql, timeout_seconds=0.5)
    assert failure.value.kind == "timeout"
    assert 400 <= failure.value.elapsed_ms < 3000
    assert run_capped(capped, "SELECT 1 AS a").rows == ((1,),)


def test_a_bad_column_is_an_engine_failure(capped):
    with pytest.raises(RunnerFailure) as failure:
        run_capped(capped, f"SELECT nope FROM {DAILY}")
    assert failure.value.kind == "engine"


@pytest.mark.parametrize(
    "value",
    [
        "CAST(1 AS DOUBLE)/0",
        "1/0",
        "CAST('NaN' AS DOUBLE)",
        "CAST('Infinity' AS DOUBLE)",
        "ARRAY[CAST('Infinity' AS DOUBLE)]",
    ],
)
def test_non_finite_numbers_become_null(runner, capped, value):
    sql = f"SELECT {value} AS a"
    expected = (([None],),) if "ARRAY" in value else ((None,),)
    assert runner.execute(sql).rows == expected
    assert run_capped(capped, sql).rows == expected


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM read_text('README.md')",
        "COPY (SELECT 1) TO 'x.csv'",
        "SELECT getenv('PATH')",
        "SET threads=8",
    ],
)
def test_files_environment_and_settings_are_out_of_reach(connection, sql):
    with pytest.raises(duckdb.Error):
        connection.cursor().execute(sql).fetchall()


def test_explain_plans_without_running(capped):
    assert "daily_snapshot" in capped.explain(
        f"SELECT coin_id FROM {DAILY}", timeout_seconds=5
    )
    with pytest.raises(RunnerFailure) as failure:
        capped.explain(f"SELECT nope FROM {DAILY}", timeout_seconds=5)
    assert isinstance(failure.value.__cause__, duckdb.BinderException)


@pytest.mark.parametrize(
    "expression",
    [
        "cardinality(sequence(1, 100000000))",
        "cardinality(sequence(1, 10000 * 10000))",
        "cardinality(sequence(DATE '2026-01-01', DATE '9999-01-01', INTERVAL '1' DAY))",
        "cardinality(sequence(DATE '2026-01-01', DATE '2026-02-01', INTERVAL '1' SECOND))",
        "cardinality(transform(sequence(1, 10), x -> cardinality(sequence(1, 10))))",
        "length(repeat('x', 2000000000))",
        "length(rpad('x', 2000000000, 'y'))",
        "length(lpad('x', 1000 * 1000000, 'y'))",
        "length(repeat(repeat('x', 1000), 1000))",
        "cardinality(generate_series(1, 100000000))",
        "cardinality(range(1, 100000000))",
    ],
)
def test_values_built_from_nothing_are_small(capped, expression):
    """DuckDB builds these in one step that ignores both the timer and the memory limit."""
    for run in (
        lambda sql: capped.explain(sql, timeout_seconds=5),
        lambda sql: run_capped(capped, sql),
    ):
        try:
            result = run(f"SELECT {expression} AS n")
        except RunnerFailure as failure:
            assert failure.kind == "engine"
            assert failure.elapsed_ms < 1000
            continue
        assert isinstance(result, str)  # a plan alone builds nothing


def test_ordinary_sequences_and_padding_still_work(capped):
    sql = f"""SELECT cardinality(sequence(min(snapshot_date), max(snapshot_date),
                                          INTERVAL '1' DAY)) AS days,
                     cardinality(sequence(1, 10)) AS n, cardinality(sequence(10, 1, -1)) AS m,
                     rpad('ab', 4, '-') AS p, repeat('x', 3) AS r FROM {DAILY}"""
    assert run_capped(capped, sql).rows == ((61, 10, 10, "ab--", "xxx"),)

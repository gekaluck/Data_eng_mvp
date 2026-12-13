"""Tests for finding captured dates a layer is still missing (D051)."""

from datetime import date

import pytest

from utils.layer_coverage import LAYER_TABLES, query_layer_dates, unfinished_dates

D = date.fromisoformat


def test_a_date_every_layer_holds_is_finished():
    captured = {D("2026-12-11"), D("2026-12-12")}
    layers = {name: set(captured) for name in LAYER_TABLES}
    assert unfinished_dates(captured, layers) == []


def test_a_date_missing_from_any_one_layer_is_unfinished():
    """Spark Gold alone missing a date is enough: the dashboards read both Golds."""
    captured = {D("2026-12-10"), D("2026-12-11"), D("2026-12-12")}
    layers = {
        "silver": set(captured),
        "spark_gold": {D("2026-12-10"), D("2026-12-12")},
        "dbt_gold": {D("2026-12-10"), D("2026-12-11")},
    }
    assert unfinished_dates(captured, layers) == [D("2026-12-11"), D("2026-12-12")]


def test_only_captured_dates_are_candidates():
    """Pre-capture Bronze files (03-15 → 03-18, D032) never reach the planner.

    The orchestrator passes only the capture bucket's dates, so a date the layers lack
    but the capture never produced is not "unfinished". It is a known gap.
    """
    captured = {D("2026-07-29")}
    layers = {name: {D("2026-07-29")} for name in LAYER_TABLES}
    assert unfinished_dates(captured, layers) == []


def test_the_run_window_bounds_the_retry():
    captured = {D("2026-11-01"), D("2026-11-15"), D("2026-11-30")}
    layers = {name: set() for name in LAYER_TABLES}
    assert unfinished_dates(
        captured, layers, start_date=D("2026-11-10"), end_date=D("2026-11-20")
    ) == [D("2026-11-15")]


class _FakeTrinoUserError(Exception):
    def __init__(self, error_name):
        super().__init__(error_name)
        self.error_name = error_name


class _FakeCursor:
    def __init__(self, tables):
        self._tables = tables
        self._rows = []

    def execute(self, sql):
        table = sql.rsplit(" ", 1)[-1]
        result = self._tables[table]
        if isinstance(result, Exception):
            raise result
        self._rows = [(d,) for d in result]

    def fetchall(self):
        return self._rows


class _FakeConnection:
    def __init__(self, tables):
        self._tables = tables
        self.closed = False

    def cursor(self):
        return _FakeCursor(self._tables)

    def close(self):
        self.closed = True


@pytest.fixture
def fake_trino(monkeypatch):
    """Point the module's lazy `import trino` at a stand-in with a scripted catalog."""
    import trino

    state = {}

    def connect(**kwargs):
        state["conn"] = _FakeConnection(state["tables"])
        return state["conn"]

    monkeypatch.setattr(trino.dbapi, "connect", connect)
    monkeypatch.setattr(trino.exceptions, "TrinoUserError", _FakeTrinoUserError)
    return state


def test_query_reads_each_layer_table(fake_trino):
    fake_trino["tables"] = {
        LAYER_TABLES["silver"]: [D("2026-12-12"), D("2026-12-13")],
        LAYER_TABLES["spark_gold"]: [D("2026-12-12")],
        LAYER_TABLES["dbt_gold"]: [D("2026-12-13")],
    }
    assert query_layer_dates() == {
        "silver": {D("2026-12-12"), D("2026-12-13")},
        "spark_gold": {D("2026-12-12")},
        "dbt_gold": {D("2026-12-13")},
    }
    assert fake_trino["conn"].closed


def test_a_table_that_does_not_exist_yet_holds_no_dates(fake_trino):
    """On a fresh stack Gold appears only after its first build; that is not an error."""
    fake_trino["tables"] = {
        LAYER_TABLES["silver"]: [D("2026-12-13")],
        LAYER_TABLES["spark_gold"]: _FakeTrinoUserError("TABLE_NOT_FOUND"),
        LAYER_TABLES["dbt_gold"]: _FakeTrinoUserError("SCHEMA_NOT_FOUND"),
    }
    assert query_layer_dates() == {
        "silver": {D("2026-12-13")},
        "spark_gold": set(),
        "dbt_gold": set(),
    }


def test_any_other_trino_error_fails_rather_than_reporting_nothing_missing(fake_trino):
    """Swallowing a real failure would read as "every layer is current" and stop the heal."""
    fake_trino["tables"] = {
        LAYER_TABLES["silver"]: _FakeTrinoUserError("PERMISSION_DENIED"),
        LAYER_TABLES["spark_gold"]: [],
        LAYER_TABLES["dbt_gold"]: [],
    }
    with pytest.raises(_FakeTrinoUserError):
        query_layer_dates()
    assert fake_trino["conn"].closed


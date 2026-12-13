"""Tests for finding captured dates a layer is still missing (D051)."""

from datetime import date

import pytest

from utils.layer_coverage import (
    LAYER_TABLES,
    gold_dependents,
    query_layer_dates,
    unfinished_dates,
)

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


def _tables(silver, spark_gold, dbt_gold, *, spark_extra=None):
    """Script every table; the extra per-date Gold tables match daily_snapshot unless given."""
    s_daily, s_rank, s_roll = LAYER_TABLES["spark_gold"]
    d_daily, d_rank, d_roll = LAYER_TABLES["dbt_gold"]
    return {
        LAYER_TABLES["silver"][0]: silver,
        s_daily: spark_gold,
        s_rank: spark_gold if spark_extra is None else spark_extra,
        s_roll: spark_gold,
        d_daily: dbt_gold,
        d_rank: dbt_gold,
        d_roll: dbt_gold,
    }


def test_query_reads_each_layer_table(fake_trino):
    fake_trino["tables"] = _tables(
        [D("2026-12-12"), D("2026-12-13")], [D("2026-12-12")], [D("2026-12-13")]
    )
    assert query_layer_dates() == {
        "silver": {D("2026-12-12"), D("2026-12-13")},
        "spark_gold": {D("2026-12-12")},
        "dbt_gold": {D("2026-12-13")},
    }
    assert fake_trino["conn"].closed


def test_a_gold_build_that_stopped_halfway_is_not_done(fake_trino):
    """daily_snapshot committed but market_cap_rank_change did not: the date is unfinished.

    Spark Gold writes its three tables one after another, so a failure in between leaves
    the first one holding the date (Codex review on #36).
    """
    both = [D("2026-12-12"), D("2026-12-13")]
    fake_trino["tables"] = _tables(both, both, both, spark_extra=[D("2026-12-12")])
    assert query_layer_dates()["spark_gold"] == {D("2026-12-12")}


def test_a_table_that_does_not_exist_yet_holds_no_dates(fake_trino):
    """On a fresh stack Gold appears only after its first build; that is not an error."""
    fake_trino["tables"] = _tables(
        [D("2026-12-13")],
        _FakeTrinoUserError("TABLE_NOT_FOUND"),
        _FakeTrinoUserError("SCHEMA_NOT_FOUND"),
    )
    assert query_layer_dates() == {
        "silver": {D("2026-12-13")},
        "spark_gold": set(),
        "dbt_gold": set(),
    }


def test_any_other_trino_error_fails_rather_than_reporting_nothing_missing(fake_trino):
    """Swallowing a real failure would read as "every layer is current" and stop the heal."""
    fake_trino["tables"] = _tables(_FakeTrinoUserError("PERMISSION_DENIED"), [], [])
    with pytest.raises(_FakeTrinoUserError):
        query_layer_dates()
    assert fake_trino["conn"].closed


def test_rewriting_silver_rebuilds_the_gold_dates_that_read_it():
    """A repaired 12-10 must rebuild 12-11 (daily change) through 01-09 (30-day rank)."""
    captured = {D("2026-12-09"), D("2026-12-10"), D("2026-12-11"), D("2027-01-09"), D("2027-01-10")}
    assert gold_dependents({D("2026-12-10")}, captured) == {D("2026-12-11"), D("2027-01-09")}


def test_the_newest_date_has_no_dependents():
    """The everyday run writes only the newest date, so it rebuilds nothing extra."""
    captured = {D("2026-12-12"), D("2026-12-13")}
    assert gold_dependents({D("2026-12-13")}, captured) == set()


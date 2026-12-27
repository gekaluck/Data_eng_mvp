"""The reader against the miniature export in conftest.py."""

import json

import pytest

from ai_agent.gold_reader import open_gold


def test_local_reader_loads_five_tables_and_nothing_else(export):
    with open_gold(export[0]) as db:
        assert len(db.execute("SHOW TABLES FROM gold.crypto_dbt").fetchall()) == 5
        assert not db.execute(
            "SELECT current_setting('enable_external_access')"
        ).fetchone()[0]


@pytest.mark.parametrize(
    "change",
    ["wrong_run", "extra", "missing", "wrong_file", "count", "date", "columns"],
)
def test_incomplete_or_inconsistent_exports_never_yield_a_connection(export, change):
    root, path = export
    record = json.loads(path.read_text())
    tables = record["tables"]
    daily = tables["daily_snapshot"]
    if change == "wrong_run":
        record["run"] = "20261201T000000Z"
    elif change == "extra":
        tables["silver"] = daily
    elif change == "missing":
        tables.pop("weekly_roll_avg")
    elif change == "wrong_file":
        daily["key"] = "../other.parquet"
    elif change == "count":
        daily["rows"] += 1
    elif change == "date":
        daily["latest_snapshot_date"] = "2026-12-23"
    else:
        daily["columns"].pop()
    path.write_text(json.dumps(record))
    with pytest.raises(ValueError), open_gold(root):
        pytest.fail("Invalid export accepted")

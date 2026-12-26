"""The reader against the miniature export in conftest.py."""

import json
from datetime import date
from pathlib import Path

import pytest

from ai_agent.demo_prices import examples
from ai_agent.gold_reader import open_gold


def test_local_reader_and_exact_price_windows(export):
    with open_gold(export[0]) as db:
        assert len(db.execute("SHOW TABLES FROM gold.crypto_dbt").fetchall()) == 5
        assert not db.execute(
            "SELECT current_setting('enable_external_access')"
        ).fetchone()[0]
        db.execute(
            "DELETE FROM gold.crypto_dbt.daily_snapshot WHERE coin_id='ethereum' AND snapshot_date='2026-10-26'"
        )
        result = examples(db)
        assert len(result["compare"]["rows"]) == 61
        assert result["compare"]["rows"][1] == ["2026-10-26", None, 10]
        assert len(result["solana"]["rows"]) == 31
        bitcoin = result["bitcoin"]["rows"]
        assert len(bitcoin) == 46
        assert ["2026-12-03", 10, None] in bitcoin
        assert bitcoin[-1] == ["2026-12-24", 10, 100]
        db.execute(
            "DELETE FROM gold.crypto_dbt.daily_snapshot WHERE coin_id='bitcoin' AND snapshot_date='2026-10-25'"
        )
        with pytest.raises(ValueError, match="Missing exact price endpoint"):
            examples(db)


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


def test_frozen_demo_prices_have_exact_endpoints():
    data = json.loads(
        (Path(__file__).parents[1] / "agent_service/ui/demo-prices.json").read_text()
    )
    for key, days in [("compare", 60), ("solana", 30), ("bitcoin", 45)]:
        rows = data[key]["rows"]
        dates = [date.fromisoformat(row[0]) for row in rows]
        assert dates == sorted(set(dates))
        assert (dates[-1] - dates[0]).days == days
        end = 2 if key == "bitcoin" else None
        assert all(value > 0 for row in (rows[0], rows[-1]) for value in row[1:end])

"""A miniature local export with the same pointer and table layout as D062."""

import json
from datetime import date
from pathlib import Path

import duckdb
import pytest

from ai_agent.demo_prices import examples
from ai_agent.gold_reader import ALLOW_LIST, open_gold


@pytest.fixture
def export(tmp_path):
    root = tmp_path / "gold-export"
    run = "20261224T021033Z"
    folder = root / "runs" / run
    folder.mkdir(parents=True)
    pointer = {
        "format_version": 1,
        "run": run,
        "exported_at": "2026-12-24T02:10:33Z",
        "latest_snapshot_date": "2026-12-24",
        "export": f"gold-export/runs/{run}/export.json",
    }
    tables = {}
    with duckdb.connect() as db:
        db.execute("""CREATE TABLE sample AS
          SELECT d::DATE snapshot_date, coin_id, 10.0::DOUBLE price_usd,
                 CASE WHEN d <> DATE '2026-12-03' THEN 100.0 END volume_usd_24hr
          FROM generate_series(DATE '2026-10-25', DATE '2026-12-24', INTERVAL 1 DAY) t(d)
          CROSS JOIN (VALUES ('ethereum'), ('bitcoin'), ('solana')) AS coins(coin_id)""")
        for full_name in json.loads(ALLOW_LIST.read_text())["tables"]:
            name = full_name.split(".")[-1]
            db.execute(
                "COPY sample TO ? (FORMAT PARQUET)", [str(folder / f"{name}.parquet")]
            )
            tables[name] = {
                "key": f"gold-export/runs/{run}/{name}.parquet",
                "rows": 183,
                "latest_snapshot_date": "2026-12-24",
                "columns": [
                    {"name": n}
                    for n in (
                        "snapshot_date",
                        "coin_id",
                        "price_usd",
                        "volume_usd_24hr",
                    )
                ],
            }
    (root / "latest.json").write_text(json.dumps(pointer))
    manifest = folder / "export.json"
    manifest.write_text(
        json.dumps(dict(**pointer, tables=tables, source="gold.crypto_dbt"))
    )
    return root, manifest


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

"""A miniature local export with the same pointer and table layout as D062."""

import json

import duckdb
import pytest

from ai_agent.gold_reader import ALLOW_LIST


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
                    {"name": "snapshot_date", "trino_type": "date"},
                    {"name": "coin_id", "trino_type": "varchar"},
                    {"name": "price_usd", "trino_type": "double"},
                    {"name": "volume_usd_24hr", "trino_type": "double"},
                ],
            }
    artifact = {"metadata": {"invocation_id": "dbt-run"}, "sources": {}}
    nodes = {
        f"model.market.{name}": {
            "resource_type": "model",
            "name": name,
            "database": "gold",
            "schema": "crypto_dbt",
            "alias": name,
            "description": f"Test copy of {name}.",
            "columns": {"coin_id": {"name": "coin_id", "description": "CoinCap id"}},
        }
        for name in tables
    }
    maps = {"parent_map": {}, "child_map": {}}
    (folder / "manifest.json").write_text(json.dumps({**artifact, **maps, "nodes": nodes}))
    (folder / "catalog.json").write_text(json.dumps({**artifact, "nodes": {}}))
    (root / "latest.json").write_text(json.dumps(pointer))
    manifest = folder / "export.json"
    manifest.write_text(
        json.dumps(dict(**pointer, tables=tables, source="gold.crypto_dbt"))
    )
    return root, manifest

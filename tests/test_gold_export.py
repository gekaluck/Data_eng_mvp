"""Tests for the Gold export to S3 (D062). No Trino, S3 or Airflow needed."""

import io
import json
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from utils.gold_export import (
    GOLD_TABLES,
    LATEST_KEY,
    TRINO_CATALOG,
    TRINO_SCHEMA,
    GoldExportError,
    arrow_type,
    export_configured,
    export_gold,
    rows_to_parquet,
    run_stamp,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
NOW = datetime(2026, 12, 20, 15, 30, 0, tzinfo=timezone.utc)

COLUMNS = [
    ("snapshot_date", "date"),
    ("coin_id", "varchar"),
    ("coin_rank", "integer"),
    ("price_usd", "double"),
    ("volume_coverage_pct", "decimal(27, 12)"),
]
ROWS = [
    (date(2026, 12, 18), "bitcoin", 1, 98123.5, Decimal("95.000000000000")),
    (date(2026, 12, 19), "ethereum", 2, 3456.25, None),
]


def fake_io(rows_by_table=None):
    written: dict[str, bytes] = {}

    def query_table(table):
        rows = ROWS if rows_by_table is None else rows_by_table[table]
        return COLUMNS, rows

    def put_bytes(key, body):
        written[key] = body

    def read_artifact(name):
        return json.dumps({"artifact": name}).encode()

    return written, query_table, put_bytes, read_artifact


def test_export_tables_are_exactly_the_agent_allow_list():
    """The hosted agent must see the same tables as the local one, no more."""
    allow_list = json.loads((REPO_ROOT / "config/ai-agent/allowed-tables.json").read_text())
    assert {f"{TRINO_CATALOG}.{TRINO_SCHEMA}.{t}" for t in GOLD_TABLES} == set(allow_list["tables"])


@pytest.mark.parametrize(
    ("trino_type", "expected"),
    [
        ("varchar", pa.string()),
        ("varchar(20)", pa.string()),
        ("integer", pa.int32()),
        ("bigint", pa.int64()),
        ("double", pa.float64()),
        ("date", pa.date32()),
        ("decimal(27, 12)", pa.decimal128(27, 12)),
        ("timestamp(6)", pa.timestamp("us")),
        ("timestamp(6) with time zone", pa.timestamp("us", tz="UTC")),
    ],
)
def test_arrow_type_maps_the_types_gold_uses(trino_type, expected):
    assert arrow_type(trino_type) == expected


def test_arrow_type_refuses_unknown_types():
    with pytest.raises(GoldExportError, match="map"):
        arrow_type("map(varchar, integer)")


def test_parquet_keeps_values_and_types():
    table = pq.read_table(io.BytesIO(rows_to_parquet(COLUMNS, ROWS)))
    assert table.schema.field("volume_coverage_pct").type == pa.decimal128(27, 12)
    assert table.schema.field("coin_rank").type == pa.int32()
    assert table.to_pylist()[0] == {
        "snapshot_date": date(2026, 12, 18),
        "coin_id": "bitcoin",
        "coin_rank": 1,
        "price_usd": 98123.5,
        "volume_coverage_pct": Decimal("95.000000000000"),
    }
    assert table.to_pylist()[1]["volume_coverage_pct"] is None


def test_run_stamp_is_utc():
    assert run_stamp(NOW) == "20261220T153000Z"


def test_export_writes_every_file_and_the_pointer_last():
    written, query_table, put_bytes, read_artifact = fake_io()
    record = export_gold(query_table, put_bytes, read_artifact, NOW)

    keys = list(written)
    run = "gold-export/runs/20261220T153000Z/"
    assert keys[-1] == LATEST_KEY
    assert keys[-2] == f"{run}export.json"
    assert {f"{run}{t}.parquet" for t in GOLD_TABLES} <= set(keys)
    assert {f"{run}manifest.json", f"{run}catalog.json"} <= set(keys)

    pointer = json.loads(written[LATEST_KEY])
    assert pointer["run"] == "20261220T153000Z"
    assert pointer["export"] == f"{run}export.json"
    assert pointer["latest_snapshot_date"] == "2026-12-19"
    assert record["tables"]["daily_snapshot"]["rows"] == 2
    assert json.loads(written[f"{run}export.json"]) == record


def test_an_empty_table_stops_the_export_before_the_pointer_moves():
    rows = {t: ROWS for t in GOLD_TABLES} | {"mc_rank_change": []}
    written, query_table, put_bytes, read_artifact = fake_io(rows)
    with pytest.raises(GoldExportError, match="mc_rank_change is empty"):
        export_gold(query_table, put_bytes, read_artifact, NOW)
    assert LATEST_KEY not in written


def test_a_missing_artifact_stops_the_export_before_the_pointer_moves():
    written, query_table, put_bytes, _ = fake_io()

    def missing(name):
        raise GoldExportError(f"{name} is missing")

    with pytest.raises(GoldExportError):
        export_gold(query_table, put_bytes, missing, NOW)
    assert LATEST_KEY not in written


@pytest.mark.parametrize(
    ("login", "bucket", "expected"),
    [
        ("AKIA123", "my-bucket", True),
        ("", "my-bucket", False),
        (None, "my-bucket", False),
        ("AKIA123", "", False),
        ("  ", " ", False),
    ],
)
def test_export_is_opt_in(login, bucket, expected):
    assert export_configured(login, bucket) is expected

"""Publish a read-only copy of Gold to S3 for the hosted agent UI (D062).

The pipeline stays local (D026): Spark, dbt, Iceberg and Trino all live on this PC.
A hosted copy of the agent UI must keep answering while the PC is off, so after each
run that built new Gold, the orchestrator copies the five Gold tables the agent may
read (the MCP allow-list) to S3 as plain Parquet, together with the dbt manifest and
catalog the agent uses to describe them.

Layout, under the capture bucket:

    gold-export/runs/20261220T153000Z/daily_snapshot.parquet   (one file per table)
    gold-export/runs/20261220T153000Z/manifest.json            (dbt artifacts)
    gold-export/runs/20261220T153000Z/catalog.json
    gold-export/runs/20261220T153000Z/export.json              (what this run holds)
    gold-export/latest.json                                    (pointer, written last)

Each run gets its own folder and `latest.json` is written only after every other file
is in place, so a reader that follows the pointer never sees a half-written export.
The writer key can put objects but not delete them; old runs are tiny and an S3
lifecycle rule can expire them.

Everything above the Airflow entry point at the bottom is pure and takes its I/O as
arguments, so it is testable without Trino, S3 or Airflow.
"""

from __future__ import annotations

import io
import json
import logging
import re
from collections.abc import Callable, Iterable, Sequence
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

EXPORT_CONN_ID = "gold_export_s3"
EXPORT_PREFIX = "gold-export/"
LATEST_KEY = f"{EXPORT_PREFIX}latest.json"
EXPORT_FORMAT_VERSION = 1

TRINO_CATALOG = "gold"
TRINO_SCHEMA = "crypto_dbt"
TRINO_USER = "gold_export"

# Exactly the tables in config/ai-agent/allowed-tables.json: the hosted agent can read
# nothing the local one can't. A test keeps the two lists equal.
GOLD_TABLES = (
    "daily_snapshot",
    "data_availability_daily",
    "latest_market_snapshot",
    "mc_rank_change",
    "weekly_roll_avg",
)
DBT_ARTIFACTS_DIR = Path("/opt/airflow/dbt/artifacts")
DBT_ARTIFACT_FILES = ("manifest.json", "catalog.json")

_DECIMAL = re.compile(r"^decimal\((\d+),\s*(\d+)\)$")
_TIMESTAMP = re.compile(r"^timestamp\(\d+\)( with time zone)?$")
_VARCHAR = re.compile(r"^varchar(\(\d+\))?$")
_SIMPLE_TYPES = {
    "boolean": pa.bool_(),
    "tinyint": pa.int8(),
    "smallint": pa.int16(),
    "integer": pa.int32(),
    "bigint": pa.int64(),
    "real": pa.float32(),
    "double": pa.float64(),
    "date": pa.date32(),
}

# (column name, Trino type name), as the Trino DB-API cursor describes a result.
Column = tuple[str, str]
QueryTable = Callable[[str], tuple[list[Column], list[Sequence[Any]]]]
PutBytes = Callable[[str, bytes], None]


class GoldExportError(RuntimeError):
    """The export cannot produce a complete, trustworthy copy of Gold."""


def arrow_type(trino_type: str) -> pa.DataType:
    """Map a Trino column type to the Arrow type its Parquet column will use.

    Unknown types fail rather than fall back to a string: a column whose type changed
    silently in the copy would make the hosted agent's answers differ from the local
    agent's for no visible reason.
    """
    name = trino_type.strip().lower()
    if name in _SIMPLE_TYPES:
        return _SIMPLE_TYPES[name]
    if _VARCHAR.fullmatch(name):
        return pa.string()
    if match := _DECIMAL.fullmatch(name):
        precision, scale = (int(part) for part in match.groups())
        return pa.decimal128(precision, scale)
    if match := _TIMESTAMP.fullmatch(name):
        return pa.timestamp("us", tz="UTC" if match.group(1) else None)
    raise GoldExportError(f"Gold export does not know how to store Trino type {trino_type!r}.")


def rows_to_parquet(columns: Sequence[Column], rows: Iterable[Sequence[Any]]) -> bytes:
    """Serialize one query result to Parquet bytes, typed from Trino's own description."""
    schema = pa.schema([(name, arrow_type(type_name)) for name, type_name in columns])
    rows = list(rows)
    arrays = {
        name: [row[index] for row in rows] for index, (name, _type) in enumerate(columns)
    }
    table = pa.Table.from_pydict(arrays, schema=schema)
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    return buffer.getvalue()


def run_stamp(now: datetime) -> str:
    """Name a run folder after its UTC start time, e.g. 20261220T153000Z."""
    return now.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def latest_snapshot_date(columns: Sequence[Column], rows: Sequence[Sequence[Any]]) -> str | None:
    """Return the newest `snapshot_date` in a result, or None when it has no rows."""
    names = [name for name, _type in columns]
    if "snapshot_date" not in names:
        raise GoldExportError("Every exported Gold table must have a snapshot_date column.")
    index = names.index("snapshot_date")
    dates = [row[index] for row in rows if isinstance(row[index], date)]
    return max(dates).isoformat() if dates else None


def export_gold(
    query_table: QueryTable,
    put_bytes: PutBytes,
    read_artifact: Callable[[str], bytes],
    now: datetime,
    tables: Sequence[str] = GOLD_TABLES,
) -> dict[str, Any]:
    """Write one complete export run, then point `latest.json` at it.

    Returns the run's `export.json` record. Any failure before the pointer is written
    leaves `latest.json` on the previous complete run.
    """
    stamp = run_stamp(now)
    run_prefix = f"{EXPORT_PREFIX}runs/{stamp}/"
    exported_tables: dict[str, Any] = {}

    for table in tables:
        columns, rows = query_table(table)
        if not rows:
            raise GoldExportError(
                f"Gold table {table} is empty. Refusing to publish an export the hosted "
                "agent would answer from as if the market had no data."
            )
        key = f"{run_prefix}{table}.parquet"
        put_bytes(key, rows_to_parquet(columns, rows))
        exported_tables[table] = {
            "key": key,
            "rows": len(rows),
            "latest_snapshot_date": latest_snapshot_date(columns, rows),
            "columns": [{"name": name, "trino_type": type_name} for name, type_name in columns],
        }
        logger.info("Exported %s: %d rows -> %s", table, len(rows), key)

    artifacts: dict[str, str] = {}
    for file_name in DBT_ARTIFACT_FILES:
        key = f"{run_prefix}{file_name}"
        put_bytes(key, read_artifact(file_name))
        artifacts[file_name] = key

    record = {
        "format_version": EXPORT_FORMAT_VERSION,
        "run": stamp,
        "exported_at": now.astimezone(timezone.utc).isoformat(),
        "source": f"{TRINO_CATALOG}.{TRINO_SCHEMA}",
        "latest_snapshot_date": max(
            (t["latest_snapshot_date"] for t in exported_tables.values() if t["latest_snapshot_date"]),
            default=None,
        ),
        "tables": exported_tables,
        "dbt_artifacts": artifacts,
    }
    record_key = f"{run_prefix}export.json"
    put_bytes(record_key, _json_bytes(record))

    # Last on purpose: until this lands, readers keep following the previous run.
    put_bytes(
        LATEST_KEY,
        _json_bytes(
            {
                "format_version": EXPORT_FORMAT_VERSION,
                "run": stamp,
                "export": record_key,
                "exported_at": record["exported_at"],
                "latest_snapshot_date": record["latest_snapshot_date"],
            }
        ),
    )
    logger.info("Gold export %s is live (latest snapshot %s).", stamp, record["latest_snapshot_date"])
    return record


def _json_bytes(payload: dict[str, Any]) -> bytes:
    return (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")


# --------------------------------------------------------------------------------------
# Airflow entry point. Imports are local so the helpers above stay importable without
# Airflow, the Trino client or AWS.
# --------------------------------------------------------------------------------------


def export_configured(login: str | None, bucket: str | None) -> bool:
    """The export is opt-in: it runs only when both a key and a bucket are set."""
    return bool((login or "").strip()) and bool((bucket or "").strip())


def export_gold_to_s3() -> dict[str, Any]:
    """Export Gold to the capture bucket, or skip when no export key is configured."""
    import os

    import trino
    from airflow.exceptions import AirflowNotFoundException, AirflowSkipException
    from airflow.hooks.base import BaseHook
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    bucket = os.getenv("CAPTURE_S3_BUCKET", "").strip()
    try:
        login = BaseHook.get_connection(EXPORT_CONN_ID).login
    except AirflowNotFoundException:
        # Containers created before D062 have no such connection at all until they
        # are recreated; that is "not configured" too, not a failure.
        login = None
    if not export_configured(login, bucket):
        # Skip rather than fail (D062): the local pipeline must work with no cloud
        # setup at all. A configured export that fails below still fails the run.
        raise AirflowSkipException(
            "Gold export is not configured (no GOLD_EXPORT_S3_ACCESS_KEY_ID or "
            "CAPTURE_S3_BUCKET in .env), so nothing was published."
        )

    trino_connection = trino.dbapi.connect(
        host=os.environ["DBT_TRINO_HOST"],
        port=int(os.environ["DBT_TRINO_PORT"]),
        user=TRINO_USER,
        catalog=TRINO_CATALOG,
        schema=TRINO_SCHEMA,
    )
    s3 = S3Hook(aws_conn_id=EXPORT_CONN_ID)

    def query_table(table: str) -> tuple[list[Column], list[Sequence[Any]]]:
        cursor = trino_connection.cursor()
        # `table` comes from GOLD_TABLES, never from user input.
        cursor.execute(f"SELECT * FROM {TRINO_CATALOG}.{TRINO_SCHEMA}.{table}")
        rows = cursor.fetchall()
        columns = [(entry[0], entry[1]) for entry in cursor.description]
        return columns, rows

    def put_bytes(key: str, body: bytes) -> None:
        s3.load_bytes(bytes_data=body, key=key, bucket_name=bucket, replace=True)

    def read_artifact(file_name: str) -> bytes:
        path = DBT_ARTIFACTS_DIR / file_name
        try:
            return path.read_bytes()
        except OSError as exc:
            raise GoldExportError(
                f"dbt artifact {path} is missing; the Gold dbt DAG publishes it."
            ) from exc

    try:
        record = export_gold(query_table, put_bytes, read_artifact, datetime.now(timezone.utc))
    finally:
        trino_connection.close()
    return {
        "run": record["run"],
        "latest_snapshot_date": record["latest_snapshot_date"],
        "rows": {name: table["rows"] for name, table in record["tables"].items()},
    }


if __name__ == "__main__":
    # Manual re-export, e.g. after a failed one (runbook: "Republish the Gold export").
    from airflow.exceptions import AirflowSkipException

    logging.basicConfig(level=logging.INFO)
    try:
        print(json.dumps(export_gold_to_s3(), indent=2))
    except AirflowSkipException as skipped:
        print(f"Skipped: {skipped}")

"""Open one complete local D062 export for trusted, offline analysis."""

import argparse
import json
import re
from contextlib import contextmanager
from pathlib import Path

import duckdb

ALLOW_LIST = Path(__file__).resolve().parents[1] / "config/ai-agent/allowed-tables.json"
SOURCE = "gold.crypto_dbt"


def _local_file(root: Path, relative: str) -> Path:
    path = (root / relative).resolve(strict=True)
    if not path.is_relative_to(root) or not path.is_file():
        raise ValueError(f"Invalid local Gold file: {relative}")
    return path


def _manifest(root: Path) -> dict:
    latest = json.loads(_local_file(root, "latest.json").read_text(encoding="utf-8"))
    run = latest["run"]
    if latest["format_version"] != 1 or not re.fullmatch(r"\d{8}T\d{6}Z", run):
        raise ValueError("Invalid Gold export pointer")
    relative = f"runs/{run}/export.json"
    if latest["export"] != f"gold-export/{relative}":
        raise ValueError("Gold pointer does not match its run")
    record = json.loads(_local_file(root, relative).read_text(encoding="utf-8"))
    for field in ("format_version", "run", "exported_at", "latest_snapshot_date"):
        if record[field] != latest[field]:
            raise ValueError(f"Gold pointer mismatch: {field}")
    allowed = json.loads(ALLOW_LIST.read_text(encoding="utf-8"))["tables"]
    names = record["tables"]
    if record["source"] != SOURCE or {f"{SOURCE}.{name}" for name in names} != set(
        allowed
    ):
        raise ValueError("Expected exactly the allowed dbt Gold tables")
    return record


@contextmanager
def open_gold(directory: Path):
    """Pin latest.json once. Expose tables only after all five pass validation.

    A private in-memory copy allows the files to be replaced after loading.
    This connection is for trusted Python callers, never arbitrary visitor SQL.
    """
    root = Path(directory).resolve(strict=True)
    record = _manifest(root)
    config = {
        "autoload_known_extensions": "false",
        "autoinstall_known_extensions": "false",
    }
    with duckdb.connect(config=config) as db:
        db.execute("ATTACH ':memory:' AS gold")
        db.execute("CREATE SCHEMA gold.crypto_dbt")
        latest_dates = []
        for name, meta in record["tables"].items():
            relative = f"runs/{record['run']}/{name}.parquet"
            if meta["key"] != f"gold-export/{relative}":
                raise ValueError(f"Wrong export run for {name}")
            path = _local_file(root, relative)
            table = f"{SOURCE}.{name}"  # checked against the repository allow-list
            db.execute(
                f"CREATE TABLE {table} AS SELECT * FROM read_parquet(?)", [str(path)]
            )
            columns = db.execute(f"DESCRIBE {table}").fetchall()
            if [c[0] for c in columns] != [c["name"] for c in meta["columns"]]:
                raise ValueError(f"Unexpected columns in {name}")
            count, latest = db.execute(
                f"SELECT count(*), max(snapshot_date) FROM {table}"
            ).fetchone()
            if (
                not count
                or count != meta["rows"]
                or not latest
                or str(latest) != meta["latest_snapshot_date"]
            ):
                raise ValueError(f"Row count or snapshot date mismatch for {name}")
            latest_dates.append(str(latest))
        if max(latest_dates) != record["latest_snapshot_date"]:
            raise ValueError("Inconsistent latest Gold snapshot date")
        db.execute("SET enable_external_access = false")
        db.execute("SET lock_configuration = true")
        yield db


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "directory", type=Path, help="Local gold-export folder containing latest.json"
    )
    with open_gold(parser.parse_args().directory) as connection:
        for (name,) in connection.execute(
            "SHOW TABLES FROM gold.crypto_dbt"
        ).fetchall():
            count, latest = connection.execute(
                f"SELECT count(*), max(snapshot_date) FROM gold.crypto_dbt.{name}"
            ).fetchone()
            print(f"{name}: {count} rows through {latest}")

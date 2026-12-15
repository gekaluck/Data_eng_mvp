"""Print how far each layer has caught up with the cloud capture (D051).

Run inside the scheduler container. `.\\scripts\\stack.ps1 coverage` does this for you:

    docker compose exec airflow-scheduler python /opt/airflow/scripts/coverage_report.py

For each layer it shows how many captured dates it holds, its newest date, and which
captured dates it is still missing. Missing dates are what the next orchestrator run will
process (D051), so a list here is normal while a catch-up is running and a problem only if
it is still there after a run finished. It also lists the days the capture never produced
(GitHub dropped the scheduled run), which no run can fill.

Read-only: it lists two buckets and runs seven SELECTs.
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dags"))
from utils.capture_sync import (  # noqa: E402
    BRONZE_BUCKET,
    BRONZE_CONN_ID,
    CAPTURE_CONN_ID,
    CAPTURE_PREFIX,
    dates_from_keys,
)
from utils.layer_coverage import query_layer_dates, unfinished_dates  # noqa: E402

ORCHESTRATOR_DAG_ID = "coincap_regular_orchestrator"
SHOW_AT_MOST = 12  # longer lists are elided in the middle


def _fmt_dates(dates) -> str:
    iso = [d.isoformat() for d in sorted(dates)]
    if len(iso) <= SHOW_AT_MOST:
        return ", ".join(iso)
    half = SHOW_AT_MOST // 2
    return ", ".join(iso[:half]) + f", ... ({len(iso) - SHOW_AT_MOST} more) ..., " + ", ".join(iso[-half:])


def _latest_orchestrator_run() -> str:
    from airflow.models import DagRun

    runs = DagRun.find(dag_id=ORCHESTRATOR_DAG_ID)
    if not runs:
        return "no runs yet"
    latest = max(runs, key=lambda r: r.queued_at or r.execution_date)
    started = latest.start_date.strftime("%Y-%m-%d %H:%M UTC") if latest.start_date else "not started"
    return f"{latest.state} - {latest.run_id} (started {started})"


def main() -> int:
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    # Airflow logs every connection lookup at INFO; this is a report, not a task log.
    logging.disable(logging.INFO)

    bucket = os.getenv("CAPTURE_S3_BUCKET", "").strip()
    if not bucket:
        print("CAPTURE_S3_BUCKET is not set; cannot compare against the capture.")
        return 1

    captured = dates_from_keys(S3Hook(aws_conn_id=CAPTURE_CONN_ID).list_keys(bucket_name=bucket, prefix=CAPTURE_PREFIX))
    bronze = dates_from_keys(S3Hook(aws_conn_id=BRONZE_CONN_ID).list_keys(bucket_name=BRONZE_BUCKET, prefix=CAPTURE_PREFIX))
    layers = {"bronze": bronze, **query_layer_dates()}

    if not captured:
        print("The capture bucket is empty.")
        return 1

    first, newest = min(captured), max(captured)
    span = {first + timedelta(days=n) for n in range((newest - first).days + 1)}
    print(f"Capture: {len(captured)} dates, {first} -> {newest}")
    never_captured = span - captured
    # A day the capture missed but Bronze holds was rebuilt from CoinCap history
    # (scripts/repair_day_from_history.py, D054). It is processed like any day, at lower
    # fidelity, and the orchestrator never retries it because it isn't in the capture.
    repaired = never_captured & bronze
    if never_captured - repaired:
        print(f"  never captured (permanent gaps): {_fmt_dates(never_captured - repaired)}")
    if repaired:
        print(f"  never captured, repaired from history: {_fmt_dates(repaired)}")
    print()

    all_current = True
    print(f"{'layer':<11} {'dates':>5}  {'newest':<10}  missing captured dates")
    for name, dates in layers.items():
        missing = unfinished_dates(captured, {name: dates})
        held = captured & dates
        latest = max(held).isoformat() if held else "-"
        print(f"{name:<11} {len(held):>5}  {latest:<10}  {_fmt_dates(missing) if missing else 'none'}")
        all_current = all_current and not missing
    print()
    print(f"Latest orchestrator run: {_latest_orchestrator_run()}")
    print("Every layer is current." if all_current else
          "Some dates are missing; the next orchestrator run processes them.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

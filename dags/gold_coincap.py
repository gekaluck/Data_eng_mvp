"""Gold layer DAG to transform Silver Iceberg tables into Gold outputs."""

import logging
import os
import sys

from airflow.decorators import dag, task
from airflow.models.param import Param
from pendulum import datetime, duration

from utils.run_dates import resolve_target_dates
from utils.subprocess_runner import format_failures, run_streaming

logger = logging.getLogger(__name__)

REQUIRED_ENVVARS = ["MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD", "MINIO_ENDPOINT"]


def validate_envvars(envvars: dict[str, str]) -> None:
    """Ensure required environment variables exist before launching Spark."""
    missing_envvars = [var for var in REQUIRED_ENVVARS if not envvars.get(var)]
    if missing_envvars:
        raise EnvironmentError(
            f"Missing required environment variables: {', '.join(missing_envvars)}"
        )


@dag(
    dag_id="gold_coincap_assets",
    description="Transform CoinCap Silver Iceberg tables into Gold Iceberg tables",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    # One run at a time (D051, I31). Two runs writing the same Iceberg tables at once
    # fail on each other's commits; a second triggered run now queues instead.
    max_active_runs=1,
    params={
        "target_date": Param(
            default=None,
            type=["null", "string"],
            description="Optional YYYY-MM-DD override for a single manual run.",
        ),
        "start_date": Param(
            default=None,
            type=["null", "string"],
            description=(
                "Optional YYYY-MM-DD start of an inclusive range to rebuild "
                "(requires end_date). Use to rebuild Gold across a backfilled window."
            ),
        ),
        "end_date": Param(
            default=None,
            type=["null", "string"],
            description="Optional YYYY-MM-DD end of an inclusive range (requires start_date).",
        ),
        "dates": Param(
            default=None,
            type=["null", "string"],
            description=(
                "Optional comma-separated YYYY-MM-DD list of exact dates; gaps allowed. "
                "The orchestrator sends this. Use instead of start_date/end_date, not with them."
            ),
        ),
    },
    default_args={
        "retries": 2,
        "retry_delay": duration(seconds=30),
        "retry_exponential_backoff": True,
    },
    tags=["gold", "coincap"],
)
def gold_coincap_assets():
    @task()
    def run_gold_transform(**context):
        """Run the Spark gold transform subprocess for each resolved target date.

        Runs a single date by default, or an inclusive start_date..end_date range
        (used to rebuild Gold across a backfilled window). Each date is independent
        and idempotent (per-date partition overwrite), so we attempt every date and
        report which ones failed rather than stopping at the first failure.
        """
        target_dates = resolve_target_dates(context)
        validate_envvars(os.environ)

        logger.info(
            "Gold transform will run for %d date(s): %s",
            len(target_dates),
            ", ".join(d.isoformat() for d in target_dates),
        )

        # date -> one-line cause, so the task's final error says *why* (I31).
        failures: dict[str, str] = {}
        for target_date in target_dates:
            target_date_str = target_date.strftime("%Y-%m-%d")
            logger.info("Starting gold transform for %s", target_date_str)

            try:
                result = run_streaming(
                    [sys.executable, "/opt/airflow/spark/gold_transform.py", target_date_str],
                    label=f"gold_transform {target_date_str}",
                    timeout=600,
                )
            except FileNotFoundError as exc:
                raise RuntimeError("Failed to start gold_transform.py subprocess") from exc

            if result.ok:
                logger.info("Gold transform complete for %s", target_date_str)
            else:
                failures[target_date_str] = result.failure_reason

        if failures:
            raise RuntimeError(format_failures("Gold transform", failures, len(target_dates)))

    run_gold_transform()


gold_coincap_assets()

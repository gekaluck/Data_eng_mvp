"""dbt Gold test DAG to validate Gold models in Trino."""

import logging
import os

from airflow.decorators import dag, task
from airflow.models.param import Param
from pendulum import datetime, duration

from utils.run_dates import resolve_target_dates
from utils.subprocess_runner import format_failures, run_streaming

logger = logging.getLogger(__name__)

REQUIRED_ENVVARS = ["DBT_TRINO_HOST", "DBT_TRINO_PORT", "DBT_TRINO_USER"]
DBT_PROJECT_DIR = "/opt/airflow/dbt"
DBT_SELECT_MODELS = [
    "daily_snapshot",
    "mc_rank_change",
    "wkly_roll_avg",
    "latest_market_snapshot",
    "data_availability_daily",
]


def validate_envvars(envvars: dict[str, str]) -> None:
    """Ensure required environment variables exist before launching dbt."""
    missing_envvars = [var for var in REQUIRED_ENVVARS if not envvars.get(var)]
    if missing_envvars:
        raise RuntimeError(
            f"Missing required environment variables: {', '.join(missing_envvars)}"
        )


@dag(
    dag_id="gold_dbt_coincap_tests",
    description="Run dbt tests for CoinCap Gold models against Trino",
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
                "Optional YYYY-MM-DD start of an inclusive range (requires end_date). "
                "Tests every date the dbt Gold build just covered."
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
        "retries": 1,
        "retry_delay": duration(seconds=30),
        "retry_exponential_backoff": True,
    },
    tags=["gold", "dbt", "test", "coincap"],
)
def gold_dbt_coincap_tests():
    @task()
    def run_dbt_gold_tests(**context):
        """Run dbt tests for the Gold models, once per resolved target date.

        Every failing date is reported rather than just the first, so one bad day in
        a catch-up window doesn't hide the state of the rest.
        """
        target_dates = resolve_target_dates(context)
        validate_envvars(os.environ)

        logger.info(
            "dbt Gold tests will run for %d date(s): %s",
            len(target_dates),
            ", ".join(d.isoformat() for d in target_dates),
        )

        # date -> one-line cause, so the task's final error says *why* (I31).
        failures: dict[str, str] = {}
        for target_date in target_dates:
            target_date_str = target_date.strftime("%Y-%m-%d")
            logger.info("Starting dbt Gold tests for %s", target_date_str)

            dbt_vars = '{"snapshot_date": "%s"}' % target_date_str
            cmd = [
                "dbt",
                "test",
                "--project-dir",
                DBT_PROJECT_DIR,
                "--profiles-dir",
                DBT_PROJECT_DIR,
                "--select",
                *DBT_SELECT_MODELS,
                "--vars",
                dbt_vars,
            ]

            try:
                result = run_streaming(cmd, label=f"dbt test {target_date_str}", timeout=900)
            except FileNotFoundError as exc:
                raise RuntimeError("Failed to start dbt subprocess") from exc

            if result.ok:
                logger.info("dbt Gold tests complete for %s", target_date_str)
            else:
                failures[target_date_str] = result.failure_reason

        if failures:
            raise RuntimeError(format_failures("dbt Gold tests", failures, len(target_dates)))

    run_dbt_gold_tests()


gold_dbt_coincap_tests()

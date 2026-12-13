"""dbt Gold layer DAG to build Gold models in Trino."""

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
DBT_ARTIFACTS_DIR = f"{DBT_PROJECT_DIR}/artifacts"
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
    dag_id="gold_dbt_coincap_assets",
    description="Build CoinCap Gold models with dbt against Trino",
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
                "Keeps dbt Gold in step with Spark Gold on a multi-day catch-up."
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
    tags=["gold", "dbt", "coincap"],
)
def gold_dbt_coincap_assets():
    @task()
    def run_dbt_gold(**context):
        """Run dbt Gold models for each resolved target date.

        Mirrors Spark Gold: a single date by default, or an inclusive range so both
        Gold implementations cover the same days after a catch-up. dbt is invoked
        once per date because the models are parameterised by a single
        `snapshot_date` var.
        """
        target_dates = resolve_target_dates(context)
        validate_envvars(os.environ)

        logger.info(
            "dbt Gold build will run for %d date(s): %s",
            len(target_dates),
            ", ".join(d.isoformat() for d in target_dates),
        )

        # date -> one-line cause, so the task's final error says *why* (I31).
        failures: dict[str, str] = {}
        for target_date in target_dates:
            target_date_str = target_date.strftime("%Y-%m-%d")
            logger.info("Starting dbt Gold build for %s", target_date_str)

            dbt_vars = '{"snapshot_date": "%s"}' % target_date_str
            cmd = [
                "dbt",
                "run",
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
                result = run_streaming(cmd, label=f"dbt run {target_date_str}", timeout=900)
            except FileNotFoundError as exc:
                raise RuntimeError("Failed to start dbt subprocess") from exc

            if result.ok:
                logger.info("dbt Gold build complete for %s", target_date_str)
            else:
                failures[target_date_str] = result.failure_reason

        if failures:
            raise RuntimeError(format_failures("dbt Gold build", failures, len(target_dates)))

    @task()
    def publish_dbt_artifacts():
        """Publish fresh manifest and catalog files for the AI metadata adapter."""
        validate_envvars(os.environ)
        cmd = [
            "dbt",
            "docs",
            "generate",
            "--project-dir",
            DBT_PROJECT_DIR,
            "--profiles-dir",
            DBT_PROJECT_DIR,
            "--target-path",
            DBT_ARTIFACTS_DIR,
        ]

        try:
            result = run_streaming(cmd, label="dbt docs generate", timeout=900)
        except FileNotFoundError as exc:
            raise RuntimeError("Failed to start dbt subprocess") from exc

        if not result.ok:
            raise RuntimeError(f"dbt docs generate failed: {result.failure_reason}")

        logger.info("Published dbt artifacts to %s", DBT_ARTIFACTS_DIR)

    run_dbt_gold() >> publish_dbt_artifacts()


gold_dbt_coincap_assets()



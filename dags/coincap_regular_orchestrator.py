"""Orchestrate the regular CoinCap Sync -> Silver -> Gold pipeline.

The daily CoinCap call now happens in the cloud (D026), so this flow no longer
fetches: it syncs whatever the cloud capture has accumulated into Bronze (D027), then
processes exactly those dates, plus every captured date Silver or either Gold table is
still missing (D051). A laptop that was off for a week catches up in a single run, and a
date a failed run left behind is retried by the next one instead of staying a hole.

There is deliberately no local CoinCap fetch anywhere in Airflow: the laptop fetch
DAG was retired (D050). Two writers to the same Bronze key would race and spend two
CoinCap credits for one day of data.
"""

from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.models.param import Param
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from pendulum import datetime, duration

from utils.capture_sync import MAX_SYNC_DATES, sync_captured_to_bronze
from utils.downstream_guard import assert_downstream_dags_ready
from utils.gold_export import export_gold_to_s3

SYNC_TASK_ID = "sync_captured_snapshots"
PLAN_TASK_ID = "plan_target_dates"
GUARD_TASK_ID = "check_downstream_dags_ready"
EXPORT_TASK_ID = "export_gold"

# This schedule is only meaningful *relative to the capture's*, so both are stated here.
# `.github/workflows/daily-capture.yml` owns the capture cron — GitHub reads that file and
# nothing reads the mirror below. `test_orchestrator_mirrors_the_real_capture_cron` parses
# the workflow and fails if the two disagree, so moving the real cron cannot leave this
# comment quietly wrong; the gap assertion measures against the workflow's value.
#
# GitHub's scheduled runs are best-effort and late, never early, and the lateness keeps
# growing: ~3.5h in July 2026, a 4.6h median in September, 7.5h in late November, with a
# worst case of 9.8h (the 00:30 UTC cron started at 10:15 UTC on 11-24). Twice a fixed
# offset was chosen to clear it, and twice the drift outgrew it, leaving every layer a
# day behind with nothing failing (I14 at one hour, I20 and I30 at five).
#
# So the orchestrator no longer guesses when the capture lands. It polls hourly
# instead (D047). The sync already skips cheaply when Bronze is current, so most runs are a
# bucket listing and a skip with no Spark. The run after the capture lands picks it up,
# at most an hour later, however late GitHub was. The same-UTC-day constraint
# (the capture labels its partition from the wall clock at fetch time) no longer
# needs a buffer: whichever hourly run sees the file processes it under its own label.
#
# The capture itself now fires every four hours and skips once the day is captured
# (D053), because drift reached 14–22h and one daily slot let 2026-12-03 pass with no
# run at all (I35). The earliest slot is 00:17, so the poll still follows it.
CAPTURE_CRON_UTC = "17 */4 * * *"
ORCHESTRATOR_CRON_UTC = "15 * * * *"

# Every DAG this orchestrator triggers. The guard task checks all of them up front so
# a paused Gold DAG fails the run before Silver spends minutes of Spark on work whose
# results nothing downstream will consume.
DOWNSTREAM_DAG_IDS = [
    "silver_coincap_assets",
    "gold_coincap_assets",
    "gold_dbt_coincap_assets",
    "gold_dbt_coincap_tests",
]

# A trigger task that runs longer than this is not working, it is stuck. Generous
# enough for a multi-day catch-up (Spark Gold builds date by date), short enough that
# a hang surfaces the same day instead of after eight (I9). Without it,
# `wait_for_completion=True` polls forever.
TRIGGER_EXECUTION_TIMEOUT = duration(hours=2)

# Downstream DAGs process exactly the dates the planning task chose, pulled from its
# XCom so they are discovered, never assumed. This is the date *list*, not the
# start/end of it: the capture can miss a day (GitHub dropped the 2026-10-11 run), and
# a start..end range would ask Silver to wait for a partition that will never exist.
# That stalled a 107-day catch-up for good, because Bronze was then already current
# and no later sync offered those dates again (I29).
_PLANNED = f"ti.xcom_pull(task_ids='{PLAN_TASK_ID}')"
TRIGGER_CONF = {
    "dates": f"{{{{ {_PLANNED}['dates'] | join(',') }}}}",
    "source_dag_id": "{{ dag.dag_id }}",
    "source_run_id": "{{ run_id }}",
}


@dag(
    dag_id="coincap_regular_orchestrator",
    description="Sync cloud-captured snapshots, then run Silver and Gold over every unfinished date",
    schedule=ORCHESTRATOR_CRON_UTC,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    # One run at a time. When the stack starts after a long gap, the scheduler can
    # create more than one run at once; on 2026-11-26 two runs synced the same 107
    # dates and triggered Silver over them twice, in parallel (I29). The hourly
    # schedule (D047) depends on this as well: a multi-hour catch-up must queue the
    # next poll, not run beside it.
    max_active_runs=1,
    params={
        "start_date": Param(
            default=None,
            type=["null", "string"],
            description="Optional YYYY-MM-DD lower bound on which captured dates to sync.",
        ),
        "end_date": Param(
            default=None,
            type=["null", "string"],
            description="Optional YYYY-MM-DD upper bound on which captured dates to sync.",
        ),
        "overwrite": Param(
            default=False,
            type="boolean",
            description="Re-sync dates already present in Bronze (repairs a bad partition).",
        ),
    },
    default_args={
        "retries": 1,
        "retry_delay": duration(minutes=1),
        "retry_exponential_backoff": True,
    },
    tags=["orchestrator", "coincap", "regular"],
)
def coincap_regular_orchestrator():

    @task(task_id=SYNC_TASK_ID)
    def sync_captured_snapshots(**context) -> dict:
        """Pull down captured days Bronze doesn't have yet."""
        return sync_captured_to_bronze(context)

    # Trino can come up a minute or two after the scheduler on boot, so this task gets
    # more patience than the DAG default before the run fails.
    @task(task_id=PLAN_TASK_ID, retries=3, retry_delay=duration(minutes=1))
    def plan_target_dates(synced: dict, **context) -> dict:
        """Choose the dates to process: the ones just synced, plus any left unfinished.

        Also any later date whose Gold reads a Silver date this run writes, up to 30 days on,
        so its changes and comparisons are recomputed (I32).

        "Unfinished" means captured, but missing from Silver or any Gold table. Those
        are dates an earlier run failed on. Bronze already has them, so the sync will
        never offer them again (I29). Retrying them here is what lets an occasional
        `docker compose up` bring every layer current with no hand-built catch-up (D051).

        Skips the run when there is nothing to do. Re-running Silver and Gold then would
        burn minutes of Spark to rewrite identical partitions, and a skipped run is an
        honest signal in the grid that the capture produced nothing new.
        """
        from datetime import date

        from utils.layer_coverage import gold_dependents, query_layer_dates, unfinished_dates
        from utils.run_dates import resolve_optional_date_param

        synced_dates = {date.fromisoformat(d) for d in synced["synced_dates"]}
        captured_dates = {date.fromisoformat(d) for d in synced["captured_dates"]}
        layer_dates = query_layer_dates()
        unfinished = set(
            unfinished_dates(
                captured_dates,
                layer_dates,
                start_date=resolve_optional_date_param(context, "start_date"),
                end_date=resolve_optional_date_param(context, "end_date"),
            )
        )
        healed = unfinished - synced_dates
        # Every date whose Silver this run writes or rewrites. Gold dates that read one of
        # them are stale and are rebuilt too (I32). That holds even outside a manual
        # start/end window: the window bounds what is synced and retried, not correctness.
        silver_rewrites = synced_dates | (unfinished - layer_dates["silver"])
        dependents = gold_dependents(silver_rewrites, captured_dates) - synced_dates - healed
        dates = sorted(synced_dates | healed | dependents)

        if not dates:
            raise AirflowSkipException(
                "Bronze is current with the capture bucket and every captured date is in "
                "Silver and both Gold tables. Nothing to process."
            )
        if len(dates) > MAX_SYNC_DATES:
            raise ValueError(
                f"{len(dates)} dates to process exceeds the {MAX_SYNC_DATES}-date cap. "
                "Narrow the run with start_date/end_date."
            )

        print(f"Processing {len(dates)} date(s): {len(synced_dates)} newly synced, "
              f"{len(healed)} retried because a layer was missing them, "
              f"{len(dependents)} rebuilt because their Gold reads a rewritten Silver date.")
        if healed:
            print("Retried: " + ", ".join(d.isoformat() for d in sorted(healed)))
        if dependents:
            print("Rebuilt: " + ", ".join(d.isoformat() for d in sorted(dependents)))
        return {
            "dates": [d.isoformat() for d in dates],
            "synced_dates": [d.isoformat() for d in sorted(synced_dates)],
            "healed_dates": [d.isoformat() for d in sorted(healed)],
            "dependent_dates": [d.isoformat() for d in sorted(dependents)],
        }

    @task(task_id=GUARD_TASK_ID)
    def check_downstream_dags_ready() -> dict:
        """Fail loudly now if a DAG we are about to trigger is paused (I9).

        Runs after planning so a day with nothing to process stays a quiet skip —
        a paused Gold DAG only matters when there is data waiting for it.
        """
        return assert_downstream_dags_ready(DOWNSTREAM_DAG_IDS)

    def _trigger(task_id: str, trigger_dag_id: str) -> TriggerDagRunOperator:
        """Build a trigger task that fails rather than waits forever."""
        return TriggerDagRunOperator(
            task_id=task_id,
            trigger_dag_id=trigger_dag_id,
            conf=TRIGGER_CONF,
            wait_for_completion=True,
            poke_interval=15,
            execution_timeout=TRIGGER_EXECUTION_TIMEOUT,
            # Re-running the orchestrator for a date it already handled would other-
            # wise collide with the existing run id and fail on a duplicate key. This
            # makes a retry or a manual replay just work.
            reset_dag_run=True,
        )

    planned = plan_target_dates(sync_captured_snapshots())
    downstream_ready = check_downstream_dags_ready()

    trigger_silver = _trigger("trigger_silver_assets", "silver_coincap_assets")
    trigger_spark_gold = _trigger("trigger_gold_assets", "gold_coincap_assets")
    trigger_dbt_gold = _trigger("trigger_gold_dbt_assets", "gold_dbt_coincap_assets")
    trigger_dbt_gold_tests = _trigger("trigger_gold_dbt_tests", "gold_dbt_coincap_tests")

    planned >> downstream_ready >> trigger_silver
    trigger_silver >> trigger_spark_gold
    trigger_silver >> trigger_dbt_gold >> trigger_dbt_gold_tests
    # The dbt tests now compare the two Gold implementations against each other (H2),
    # so they must wait for the Spark branch as well. Left parallel, a slower Spark
    # Gold would make the comparison test fail on a date it simply had not built yet.
    trigger_spark_gold >> trigger_dbt_gold_tests

    @task(task_id=EXPORT_TASK_ID)
    def export_gold() -> dict:
        """Publish Gold to S3 for the hosted agent UI, once it has passed its tests.

        Skips when no export key is configured (D062). Runs only after a run that
        built Gold, so the copy is never older than the last tested Gold.
        """
        return export_gold_to_s3()

    trigger_dbt_gold_tests >> export_gold()


coincap_regular_orchestrator()

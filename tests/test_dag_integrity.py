"""DAG integrity tests - verify DAGs load without import errors."""

import re
from pathlib import Path

import pytest
from airflow.models import DagBag
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

# The capture workflow, from either the repo root (host) or the container's mount.
CAPTURE_WORKFLOW_CANDIDATES = (
    Path(__file__).resolve().parent.parent / ".github" / "workflows" / "daily-capture.yml",
    Path("/opt/airflow/.github/workflows/daily-capture.yml"),
)
_CRON_RE = re.compile(r"""^\s*-\s*cron:\s*["']([^"']+)["']""", re.MULTILINE)


def _capture_cron_from_workflow(candidates=CAPTURE_WORKFLOW_CANDIDATES) -> str:
    """Read the capture's schedule from the file GitHub actually obeys.

    Deliberately fails rather than skips when the workflow can't be found: a test
    that quietly stops running is how the schedule coupling drifts in the first place.
    A regex avoids a PyYAML dependency for one line of a file we control.
    """
    for path in candidates:
        if path.is_file():
            crons = _CRON_RE.findall(path.read_text(encoding="utf-8"))
            assert len(crons) == 1, f"expected exactly one cron in {path}, found {crons}"
            return crons[0].strip()

    raise AssertionError(
        "Could not read .github/workflows/daily-capture.yml from "
        + " or ".join(str(p) for p in candidates)
        + ". In Docker it comes from the read-only .github mount in docker-compose.yml."
    )


def _write_workflow(directory: Path, cron: str) -> Path:
    path = directory / "daily-capture.yml"
    path.write_text(f'on:\n  schedule:\n    - cron: "{cron}"\n', encoding="utf-8")
    return path


def test_capture_cron_parser_reads_the_schedule(tmp_path):
    """The schedule assertions are only worth anything if this really parses the file."""
    assert _capture_cron_from_workflow([_write_workflow(tmp_path, "15 3 * * *")]) == "15 3 * * *"


def test_capture_cron_parser_fails_when_the_workflow_is_missing(tmp_path):
    """A missing workflow must fail loudly rather than skip the coupling checks."""
    with pytest.raises(AssertionError, match="Could not read"):
        _capture_cron_from_workflow([tmp_path / "nope.yml"])


@pytest.fixture(scope="module")
def dagbag():
    """Load all DAGs from the default dags_folder."""
    return DagBag(include_examples=False)


class TestDagIntegrity:
    """Ensure all DAGs parse and have expected structure."""

    def test_no_import_errors(self, dagbag):
        """No DAG file should have import errors."""
        assert dagbag.import_errors == {}, (
            f"DAG import errors: {dagbag.import_errors}"
        )

    def test_only_the_daily_pipeline_dags_exist(self, dagbag):
        """The DAG inventory is exactly the daily pipeline (D050).

        Five DAGs were retired on 2026-12-13 once nothing ran them: the M1 hello_world
        check, the laptop CoinCap fetch the cloud capture replaced (D027), the standalone
        sync the orchestrator already does, and both history backfills (D032). A new DAG
        is welcome, but it should be added here on purpose, not drift in, and a retired
        one should not come back by accident.
        """
        assert set(dagbag.dags) == {
            "coincap_regular_orchestrator",
            "silver_coincap_assets",
            "gold_coincap_assets",
            "gold_dbt_coincap_assets",
            "gold_dbt_coincap_tests",
        }

    def test_silver_dag_exists(self, dagbag):
        """The silver_coincap_assets DAG should be present."""
        assert "silver_coincap_assets" in dagbag.dags

    def test_silver_dag_tasks(self, dagbag):
        """Silver DAG must wait for Bronze, then run the Spark transform when run directly."""
        dag = dagbag.dags["silver_coincap_assets"]
        task_ids = {t.task_id for t in dag.tasks}
        assert task_ids == {"wait_for_bronze", "run_silver_transform"}

    def test_silver_dag_task_order(self, dagbag):
        """Silver sensor should be upstream of the transform task."""
        dag = dagbag.dags["silver_coincap_assets"]
        wait_task = dag.get_task("wait_for_bronze")
        assert "run_silver_transform" in {t.task_id for t in wait_task.downstream_list}

    def test_silver_dag_has_target_date_param(self, dagbag):
        """Silver DAG should expose a manual target_date override."""
        dag = dagbag.dags["silver_coincap_assets"]
        assert "target_date" in dag.params

    def test_silver_dag_tags(self, dagbag):
        """Silver DAG should be tagged for filtering in the UI."""
        dag = dagbag.dags["silver_coincap_assets"]
        assert "silver" in dag.tags
        assert "coincap" in dag.tags

    def test_gold_dag_exists(self, dagbag):
        """The gold_coincap_assets DAG should be present."""
        assert "gold_coincap_assets" in dagbag.dags

    def test_gold_dag_has_one_task(self, dagbag):
        """Gold DAG should run the Spark transform task only."""
        dag = dagbag.dags["gold_coincap_assets"]
        task_ids = {t.task_id for t in dag.tasks}
        assert task_ids == {"run_gold_transform"}

    def test_gold_dag_has_target_date_param(self, dagbag):
        """Gold DAG should expose a manual target_date override."""
        dag = dagbag.dags["gold_coincap_assets"]
        assert "target_date" in dag.params

    def test_gold_dag_tags(self, dagbag):
        """Gold DAG should be tagged for filtering in the UI."""
        dag = dagbag.dags["gold_coincap_assets"]
        assert "gold" in dag.tags
        assert "coincap" in dag.tags

    def test_dbt_gold_dag_exists(self, dagbag):
        """The gold_dbt_coincap_assets DAG should be present."""
        assert "gold_dbt_coincap_assets" in dagbag.dags

    def test_dbt_gold_dag_builds_then_publishes_artifacts(self, dagbag):
        """dbt Gold DAG should publish metadata only after the model build succeeds."""
        dag = dagbag.dags["gold_dbt_coincap_assets"]
        task_ids = {t.task_id for t in dag.tasks}
        assert task_ids == {"run_dbt_gold", "publish_dbt_artifacts"}
        assert dag.get_task("run_dbt_gold").downstream_task_ids == {
            "publish_dbt_artifacts"
        }

    def test_dbt_gold_dag_has_target_date_param(self, dagbag):
        """dbt Gold DAG should expose a manual target_date override."""
        dag = dagbag.dags["gold_dbt_coincap_assets"]
        assert "target_date" in dag.params

    def test_dbt_gold_dag_tags(self, dagbag):
        """dbt Gold DAG should be tagged for filtering in the UI."""
        dag = dagbag.dags["gold_dbt_coincap_assets"]
        assert "gold" in dag.tags
        assert "dbt" in dag.tags
        assert "coincap" in dag.tags

    def test_dbt_gold_test_dag_exists(self, dagbag):
        """The gold_dbt_coincap_tests DAG should be present."""
        assert "gold_dbt_coincap_tests" in dagbag.dags

    def test_dbt_gold_test_dag_has_one_task(self, dagbag):
        """dbt Gold test DAG should run the dbt test task only."""
        dag = dagbag.dags["gold_dbt_coincap_tests"]
        task_ids = {t.task_id for t in dag.tasks}
        assert task_ids == {"run_dbt_gold_tests"}

    def test_dbt_gold_test_dag_has_target_date_param(self, dagbag):
        """dbt Gold test DAG should expose a manual target_date override."""
        dag = dagbag.dags["gold_dbt_coincap_tests"]
        assert "target_date" in dag.params

    def test_dbt_gold_test_dag_tags(self, dagbag):
        """dbt Gold test DAG should be tagged for filtering in the UI."""
        dag = dagbag.dags["gold_dbt_coincap_tests"]
        assert "gold" in dag.tags
        assert "dbt" in dag.tags
        assert "test" in dag.tags
        assert "coincap" in dag.tags

    def test_orchestrator_dag_exists(self, dagbag):
        """The regular CoinCap orchestrator DAG should be present."""
        assert "coincap_regular_orchestrator" in dagbag.dags

    def test_orchestrator_dag_tasks(self, dagbag):
        """The orchestrator syncs captured snapshots, then runs Silver and both Gold branches."""
        dag = dagbag.dags["coincap_regular_orchestrator"]
        task_ids = {t.task_id for t in dag.tasks}
        assert task_ids == {
            "sync_captured_snapshots",
            "plan_target_dates",
            "check_downstream_dags_ready",
            "trigger_silver_assets",
            "trigger_gold_assets",
            "trigger_gold_dbt_assets",
            "trigger_gold_dbt_tests",
            "export_gold",
        }

    def test_gold_export_waits_for_the_gold_tests(self, dagbag):
        """Only Gold that passed its tests is published (D062)."""
        dag = dagbag.dags["coincap_regular_orchestrator"]
        assert dag.get_task("export_gold").upstream_task_ids == {"trigger_gold_dbt_tests"}

    def test_every_trigger_task_has_an_execution_timeout(self, dagbag):
        """An untimed `wait_for_completion=True` waits forever.

        That is I9: two Gold DAGs were paused, their triggered runs sat in `queued`,
        and the orchestrator polled them for 8 days while nothing alerted. A timeout
        turns an indefinite wait into a failed task.
        """
        dag = dagbag.dags["coincap_regular_orchestrator"]
        trigger_tasks = [
            task for task in dag.tasks if isinstance(task, TriggerDagRunOperator)
        ]
        assert trigger_tasks, "expected the orchestrator to trigger downstream DAGs"
        for task in trigger_tasks:
            assert task.execution_timeout is not None, (
                f"{task.task_id} can wait forever; give it an execution_timeout"
            )

    def test_orchestrator_checks_downstream_dags_before_triggering(self, dagbag):
        """The paused check must run before the first trigger, not alongside it."""
        dag = dagbag.dags["coincap_regular_orchestrator"]
        guard_task = dag.get_task("check_downstream_dags_ready")
        assert "trigger_silver_assets" in {t.task_id for t in guard_task.downstream_list}

    def test_orchestrator_does_not_fetch_from_coincap(self, dagbag):
        """The daily CoinCap call belongs to the cloud capture now (D027).

        Chaining the local Bronze fetch here again would put two writers on the same
        Bronze key and spend two API credits for one day of data.
        """
        dag = dagbag.dags["coincap_regular_orchestrator"]
        assert "trigger_bronze_assets" not in {t.task_id for t in dag.tasks}

    def test_orchestrator_dag_task_order(self, dagbag):
        """Sync, plan, the paused check, then Silver, then Gold, with dbt tests last."""
        dag = dagbag.dags["coincap_regular_orchestrator"]
        sync_task = dag.get_task("sync_captured_snapshots")
        assert {t.task_id for t in sync_task.downstream_list} == {"plan_target_dates"}
        plan_task = dag.get_task("plan_target_dates")
        assert "check_downstream_dags_ready" in {t.task_id for t in plan_task.downstream_list}
        silver_task = dag.get_task("trigger_silver_assets")
        downstream_ids = {t.task_id for t in silver_task.downstream_list}
        assert "trigger_gold_assets" in downstream_ids
        assert "trigger_gold_dbt_assets" in downstream_ids
        dbt_gold_task = dag.get_task("trigger_gold_dbt_assets")
        assert "trigger_gold_dbt_tests" in {
            t.task_id for t in dbt_gold_task.downstream_list
        }

    def test_orchestrator_mirrors_the_real_capture_cron(self):
        """The DAG's copy of the capture cron must match the workflow that owns it.

        The workflow file is the authoritative schedule — GitHub reads it, nothing
        reads the DAG's constant. Without this check the gap test below would compare
        two values from the same file and keep passing after someone moved the real
        capture, which is exactly how I20 happened.
        """
        from coincap_regular_orchestrator import CAPTURE_CRON_UTC

        assert _capture_cron_from_workflow() == CAPTURE_CRON_UTC, (
            "CAPTURE_CRON_UTC in dags/coincap_regular_orchestrator.py no longer matches "
            ".github/workflows/daily-capture.yml. Update it, and re-check the orchestrator's "
            "own schedule against it (D034)."
        )

    def test_orchestrator_runs_well_after_the_capture_cron(self, dagbag):
        """However late the capture lands, an orchestrator run follows within an hour.

        This coupling failed three times with a fixed offset. I14: the orchestrator
        ran at 00:00 UTC, before the 00:30 UTC capture. I20: ~3.5h of drift swallowed
        the one-hour buffer. I30: drift kept growing (9.8h worst case by 2026-11-24) and
        swallowed the five-hour one. Each time the layers sat a day behind with
        nothing failing.

        So the orchestrator polls instead (D047). The test simulates the capture
        landing at every minute of the UTC day after its own cron time, from on time to
        23:59, and asserts the next orchestrator run comes within 60 minutes. No drift
        assumption is left to outgrow. The capture side is read from the workflow file,
        so moving the real cron still re-checks this.
        """
        from datetime import datetime, timedelta, timezone

        from croniter import croniter

        from coincap_regular_orchestrator import ORCHESTRATOR_CRON_UTC

        # Start just before midnight so get_next() returns this day's capture slot.
        day_start = datetime(2026, 11, 24, tzinfo=timezone.utc)
        capture_slot = croniter(_capture_cron_from_workflow(), day_start - timedelta(seconds=1)).get_next(datetime)
        assert capture_slot.date() == day_start.date(), "expected the capture's first slot to fall on this UTC day"

        worst_wait = 0.0
        landed = capture_slot
        while landed.date() == day_start.date():
            # The first orchestrator run strictly after the file lands.
            next_run = croniter(ORCHESTRATOR_CRON_UTC, landed).get_next(datetime)
            worst_wait = max(worst_wait, (next_run - landed).total_seconds() / 60)
            landed += timedelta(minutes=1)

        assert worst_wait <= 60, (
            f"a capture can wait {worst_wait:.0f}min for the next orchestrator run; "
            "GitHub's drift is routinely hours and growing, so a fixed offset will be "
            "outrun again (I14, I20, I30)"
        )
        assert dagbag.dags["coincap_regular_orchestrator"].schedule_interval == ORCHESTRATOR_CRON_UTC

    def test_range_capable_dags_accept_start_and_end_date(self, dagbag):
        """Every DAG in the catch-up path must accept the range the sync discovers.

        If one of these silently ignored start_date/end_date it would process only a
        single day of a multi-day catch-up, leaving the layers out of step.
        """
        for dag_id in (
            "silver_coincap_assets",
            "gold_coincap_assets",
            "gold_dbt_coincap_assets",
            "gold_dbt_coincap_tests",
        ):
            params = dagbag.dags[dag_id].params
            assert "start_date" in params, f"{dag_id} is missing the start_date param"
            assert "end_date" in params, f"{dag_id} is missing the end_date param"
            assert "dates" in params, f"{dag_id} is missing the dates param"

    def test_orchestrator_hands_downstream_the_exact_planned_dates(self, dagbag):
        """A gapped date list must reach Silver with its gap intact (I29).

        Renders the real trigger conf against a plan with a hole in it, then
        resolves it the way the downstream DAGs do. The old start/end conf expanded
        this to four dates, and Silver's sensor waited an hour for the missing one.
        """
        from jinja2 import Template

        from utils.run_dates import resolve_target_dates

        class FakeTI:
            def xcom_pull(self, task_ids):
                assert task_ids == "plan_target_dates"
                return {
                    "dates": ["2026-10-09", "2026-10-10", "2026-10-12"],
                    "synced_dates": ["2026-10-12"],
                    "healed_dates": ["2026-10-09", "2026-10-10"],
                }

        class FakeDagRun:
            def __init__(self, conf):
                self.conf = conf

        dag = dagbag.dags["coincap_regular_orchestrator"]
        trigger = dag.get_task("trigger_silver_assets")
        assert "start_date" not in trigger.conf and "end_date" not in trigger.conf
        rendered = Template(trigger.conf["dates"]).render(ti=FakeTI())

        dates = resolve_target_dates({"dag_run": FakeDagRun({"dates": rendered})})
        assert [d.isoformat() for d in dates] == ["2026-10-09", "2026-10-10", "2026-10-12"]

    def test_orchestrator_runs_one_at_a_time(self, dagbag):
        """Two catch-up runs at once sync the same dates and run Silver over them twice (I29)."""
        assert dagbag.dags["coincap_regular_orchestrator"].max_active_runs == 1

    def test_every_writing_dag_runs_one_at_a_time(self, dagbag):
        """Two runs of a DAG that commits to Iceberg fail on each other (I31).

        The orchestrator's own limit did not stop it: at boot the scheduler acted on
        the stale stored DAG before parsing the new file. These DAG files rarely change,
        so their limit is in force at boot, and a second triggered run queues.
        """
        for dag_id in (
            "silver_coincap_assets",
            "gold_coincap_assets",
            "gold_dbt_coincap_assets",
            "gold_dbt_coincap_tests",
        ):
            assert dagbag.dags[dag_id].max_active_runs == 1, f"{dag_id} can run twice at once"


class TestPlanTargetDates:
    """The planning task retries captured dates a layer is missing (D051)."""

    @staticmethod
    def _plan(dagbag, monkeypatch, *, synced, captured, layers, conf=None):
        import utils.layer_coverage

        monkeypatch.setattr(utils.layer_coverage, "query_layer_dates", lambda: layers)

        class FakeDagRun:
            def __init__(self, conf):
                self.conf = conf

        task = dagbag.dags["coincap_regular_orchestrator"].get_task("plan_target_dates")
        return task.python_callable(
            {"synced_dates": synced, "captured_dates": captured},
            dag_run=FakeDagRun(conf or {}),
        )

    def test_retries_dates_a_failed_run_left_behind(self, dagbag, monkeypatch):
        """12-10 synced on an earlier run but never reached Spark Gold. Nothing new synced."""
        from datetime import date

        captured = ["2026-12-10", "2026-12-11", "2026-12-12"]
        done = {date.fromisoformat(d) for d in captured}
        plan = self._plan(
            dagbag,
            monkeypatch,
            synced=[],
            captured=captured,
            layers={"silver": done, "spark_gold": done - {date(2026, 12, 10)}, "dbt_gold": done},
        )
        assert plan == {
            "dates": ["2026-12-10"],
            "synced_dates": [],
            "healed_dates": ["2026-12-10"],
            # Silver already had 12-10, so no later Gold read a missing day.
            "dependent_dates": [],
        }

    def test_combines_new_and_unfinished_dates(self, dagbag, monkeypatch):
        from datetime import date

        plan = self._plan(
            dagbag,
            monkeypatch,
            synced=["2026-12-13"],
            captured=["2026-12-11", "2026-12-12", "2026-12-13"],
            layers={name: {date(2026, 12, 12)} for name in ("silver", "spark_gold", "dbt_gold")},
        )
        # 12-12 is present everywhere, but its Gold read 12-11, which Silver is about to get.
        assert plan["dates"] == ["2026-12-11", "2026-12-12", "2026-12-13"]
        assert plan["synced_dates"] == ["2026-12-13"]
        assert plan["healed_dates"] == ["2026-12-11"]
        assert plan["dependent_dates"] == ["2026-12-12"]

    def test_skips_when_everything_is_current(self, dagbag, monkeypatch):
        from datetime import date

        from airflow.exceptions import AirflowSkipException

        with pytest.raises(AirflowSkipException):
            self._plan(
                dagbag,
                monkeypatch,
                synced=[],
                captured=["2026-12-13"],
                layers={name: {date(2026, 12, 13)} for name in ("silver", "spark_gold", "dbt_gold")},
            )

    def test_a_manual_window_bounds_the_retry(self, dagbag, monkeypatch):
        plan = self._plan(
            dagbag,
            monkeypatch,
            synced=[],
            # Far enough apart that no date is within Gold's 30-day look-back of another.
            captured=["2026-10-01", "2026-11-15", "2026-12-31"],
            layers={name: set() for name in ("silver", "spark_gold", "dbt_gold")},
            conf={"start_date": "2026-11-10", "end_date": "2026-11-20"},
        )
        assert plan["dates"] == ["2026-11-15"]

    def test_repairing_silver_rebuilds_the_later_gold_that_read_it(self, dagbag, monkeypatch):
        """Silver lacked 12-10 when 12-11's Gold was built, so 12-11's change is null (I32).

        Healing 12-10 alone would leave that null in place with every date present, and
        the next run would skip. 12-11 must be rebuilt in the same run.
        """
        from datetime import date

        captured = ["2026-12-09", "2026-12-10", "2026-12-11"]
        everything = {date.fromisoformat(d) for d in captured}
        plan = self._plan(
            dagbag,
            monkeypatch,
            synced=[],
            captured=captured,
            layers={
                "silver": everything - {date(2026, 12, 10)},
                "spark_gold": everything - {date(2026, 12, 10)},
                "dbt_gold": everything - {date(2026, 12, 10)},
            },
        )
        assert plan["dates"] == ["2026-12-10", "2026-12-11"]
        assert plan["healed_dates"] == ["2026-12-10"]
        assert plan["dependent_dates"] == ["2026-12-11"]

"""Start a catch-up now instead of waiting for the next hourly poll (D051).

`.\\scripts\\stack.ps1 up` runs this after the containers start, so an occasional
`up` is enough to bring every layer current:

    docker compose exec airflow-scheduler python /opt/airflow/scripts/catch_up.py --since <UTC ISO time> [--wait]

1. Waits until the scheduler has parsed the orchestrator file *after* `--since`. Until
   then it acts on the DAG stored in its database, which after a `git pull` with the
   stack down is the old one (I31).
2. Refuses to trigger a paused orchestrator. That run would sit in `queued` forever (I9),
   and unpausing is the operator's call, not this script's.
3. Triggers one orchestrator run. If another run is already active, this one queues
   behind it (`max_active_runs=1`) and then finds little or nothing left to do. That is
   cheap, and it saves guessing whether the active run predates the current DAG file.
4. With `--wait`, follows that run to the end, then prints the coverage report.

The run itself syncs new captures and retries every captured date a layer is missing,
so there is no window to choose.
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ORCHESTRATOR_DAG_ID = "coincap_regular_orchestrator"
PARSE_TIMEOUT_SECONDS = 300
POLL_SECONDS = 30
# The orchestrator's own triggers time out at 2h each; a long catch-up chains several.
RUN_TIMEOUT_SECONDS = 8 * 3600


def _wait_for_fresh_parse(since: datetime) -> None:
    from airflow.models import DagModel
    from airflow.utils.session import create_session

    deadline = time.monotonic() + PARSE_TIMEOUT_SECONDS
    while True:
        with create_session() as session:
            model = session.get(DagModel, ORCHESTRATOR_DAG_ID)
            parsed = model.last_parsed_time if model else None
            paused = model.is_paused if model else None
        if parsed and parsed >= since:
            if paused:
                raise SystemExit(
                    f"{ORCHESTRATOR_DAG_ID} is paused, so a triggered run would wait forever (I9). "
                    "Unpause it in the Airflow UI and run this again."
                )
            print(f"Orchestrator parsed at {parsed:%H:%M:%S} UTC.")
            return
        if time.monotonic() > deadline:
            raise SystemExit(
                f"The scheduler has not parsed {ORCHESTRATOR_DAG_ID} since {since:%H:%M:%S} UTC "
                f"after {PARSE_TIMEOUT_SECONDS}s. Check `docker compose logs airflow-scheduler` "
                "for import errors."
            )
        time.sleep(5)


def _trigger() -> str:
    from airflow.api.common.trigger_dag import trigger_dag

    run_id = f"manual__startup_{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%S}"
    trigger_dag(dag_id=ORCHESTRATOR_DAG_ID, run_id=run_id, conf={})
    print(f"Triggered {run_id}. It syncs new captures and retries any date a layer is missing.")
    return run_id


def _follow(run_id: str) -> str:
    from airflow.models import DagRun

    deadline = time.monotonic() + RUN_TIMEOUT_SECONDS
    last_state = None
    while time.monotonic() < deadline:
        runs = DagRun.find(dag_id=ORCHESTRATOR_DAG_ID, run_id=run_id)
        state = runs[0].state if runs else "missing"
        if state != last_state:
            print(f"{datetime.now(timezone.utc):%H:%M:%S} UTC  {run_id}: {state}")
            last_state = state
        if state in ("success", "failed"):
            return state
        time.sleep(POLL_SECONDS)
    print(f"Stopped waiting after {RUN_TIMEOUT_SECONDS // 3600}h; the run is still {last_state}.")
    return str(last_state)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--since", required=True, help="UTC ISO time the stack was started")
    parser.add_argument("--wait", action="store_true", help="follow the run, then report coverage")
    args = parser.parse_args()

    logging.disable(logging.INFO)
    since = datetime.fromisoformat(args.since)
    if since.tzinfo is None:
        since = since.replace(tzinfo=timezone.utc)

    _wait_for_fresh_parse(since)
    run_id = _trigger()
    if not args.wait:
        return 0

    state = _follow(run_id)
    print()
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from coverage_report import main as coverage_main

    coverage_main()
    return 0 if state == "success" else 1


if __name__ == "__main__":
    sys.exit(main())

"""Tests for the streaming subprocess runner used by every Spark/dbt DAG (I31).

These run real child processes (`sys.executable -c ...`) rather than mocking Popen:
the behaviours that matter (line-by-line arrival, output surviving a kill, a JVM-like
grandchild holding the pipes open) only exist with a real process.
"""

import logging
import os
import sys
import time
from pathlib import Path

import pytest

from utils.subprocess_runner import format_failures, run_streaming

LOGGER = "utils.subprocess_runner"

# The stderr shape of a failed Spark write, as logged on 2026-12-13 (I31): a Python
# traceback, Py4J's generic wrapper, then the Java exception that actually explains it.
SPARK_FAILURE_STDERR = """\
26/12/13 18:33:03 INFO SparkContext: Running Spark version 3.5.1
26/12/13 18:33:03 ERROR ReplaceDataExec: Data source write support IcebergBatchWrite(table=silver.crypto.coins, format=PARQUET) is aborting.
Traceback (most recent call last):
  File "/opt/airflow/spark/silver_transform.py", line 260, in <module>
    transform(spark, logical_date)
py4j.protocol.Py4JJavaError: An error occurred while calling o60.sql.
: org.apache.iceberg.exceptions.ValidationException: Found conflicting files that can contain records matching true: [s3a://silver/iceberg/crypto/coins/data/00000-10-x.parquet]
\tat org.apache.iceberg.MergingSnapshotProducer.validateAddedDataFiles(MergingSnapshotProducer.java:340)
"""


def python(code: str) -> list[str]:
    return [sys.executable, "-c", code]


@pytest.fixture
def logs(caplog):
    caplog.set_level(logging.INFO, logger=LOGGER)
    return caplog


def test_success_keeps_both_streams_and_logs_each_line_with_its_label(logs):
    result = run_streaming(
        python("import sys; print('out one'); print('out two'); print('err one', file=sys.stderr)"),
        label="silver_transform 2026-12-10",
        timeout=30,
    )

    assert result.ok
    assert result.returncode == 0
    assert result.failure_reason == ""
    assert result.stdout == "out one\nout two"
    assert result.stderr == "err one"
    messages = [r.getMessage() for r in logs.records]
    assert "[silver_transform 2026-12-10 stdout] out one" in messages
    assert "[silver_transform 2026-12-10 stderr] err one" in messages


def test_a_spark_failure_names_the_java_exception_not_the_wrappers(logs):
    code = f"import sys; sys.stderr.write({SPARK_FAILURE_STDERR!r}); sys.exit(1)"
    result = run_streaming(python(code), label="silver_transform 2026-12-10", timeout=30)

    assert not result.ok
    assert result.returncode == 1
    # Not "Traceback ...", not Py4J's "An error occurred while calling o60.sql."
    assert result.failure_reason.startswith(
        "org.apache.iceberg.exceptions.ValidationException: Found conflicting files"
    )
    assert len(result.failure_reason) <= 300


def test_error_lines_are_logged_at_error_and_routine_lines_at_info(logs):
    code = f"import sys; sys.stderr.write({SPARK_FAILURE_STDERR!r}); sys.exit(1)"
    run_streaming(python(code), label="t", timeout=30)

    level_of = {r.getMessage(): r.levelno for r in logs.records}
    assert level_of["[t stderr] 26/12/13 18:33:03 INFO SparkContext: Running Spark version 3.5.1"] == logging.INFO
    assert any(
        msg.startswith("[t stderr] : org.apache.iceberg.exceptions.ValidationException")
        and level == logging.ERROR
        for msg, level in level_of.items()
    )
    # The run's own one-line verdict is logged too, so it is findable by searching ERROR.
    assert any(
        msg.startswith("[t] failed: org.apache.iceberg") for msg in level_of
    )


def test_dbt_summary_counters_are_not_treated_as_errors(logs):
    result = run_streaming(
        python("print('Done. PASS=5 WARN=0 ERROR=0 SKIP=0 TOTAL=5'); print('FAIL=0')"),
        label="dbt test",
        timeout=30,
    )

    assert result.ok
    assert result.error_lines == []
    assert all(r.levelno == logging.INFO for r in logs.records)


def test_a_dbt_failure_reports_its_error_line():
    code = (
        "print('12:00:01  1 of 5 START sql table model gold.daily_snapshot'); "
        "print('12:00:02  1 of 5 ERROR creating sql table model gold.daily_snapshot'); "
        "print('Done. PASS=4 WARN=0 ERROR=1 SKIP=0 TOTAL=5'); "
        "raise SystemExit(1)"
    )
    result = run_streaming(python(code), label="dbt run", timeout=30)

    assert not result.ok
    assert result.failure_reason == "12:00:02  1 of 5 ERROR creating sql table model gold.daily_snapshot"


def test_a_nonzero_exit_with_no_error_line_still_says_something():
    result = run_streaming(python("raise SystemExit(3)"), label="t", timeout=30)

    assert result.failure_reason == "exit code 3, no error line in output"


def test_a_timeout_keeps_the_output_written_before_the_kill(logs):
    """The old runner logged only "timed out" and dropped this output.

    It also only passes if lines arrive while the child runs: without
    PYTHONUNBUFFERED the child's print would still be in its buffer when killed.
    """
    code = (
        "import time; print('processed 40 of 107 dates'); "
        "print('RuntimeError: Spark stalled', flush=False); time.sleep(60)"
    )
    started = time.monotonic()
    result = run_streaming(python(code), label="t", timeout=2)

    assert time.monotonic() - started < 20
    assert result.timed_out
    assert result.returncode is None
    assert not result.ok
    assert "processed 40 of 107 dates" in result.stdout
    assert result.failure_reason == "timed out after 2s; RuntimeError: Spark stalled"
    assert "[t stdout] processed 40 of 107 dates" in [r.getMessage() for r in logs.records]


@pytest.mark.skipif(not hasattr(os, "killpg"), reason="process groups are POSIX-only")
def test_a_timeout_also_kills_a_grandchild_that_holds_the_pipes():
    """Spark's driver forks a JVM that inherits stdout/stderr. If only the direct
    child were killed, the JVM would keep the pipes open and the task would hang."""
    code = (
        "import subprocess, sys, time; "
        "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)']); "
        "print('started grandchild'); time.sleep(120)"
    )
    started = time.monotonic()
    result = run_streaming(python(code), label="t", timeout=2)

    assert result.timed_out
    assert time.monotonic() - started < 20
    assert "started grandchild" in result.stdout


@pytest.mark.skipif(not hasattr(os, "killpg"), reason="process groups are POSIX-only")
def test_the_timeout_still_holds_when_the_child_exits_but_a_descendant_keeps_the_pipes():
    """Codex review on #34: the direct child exits at once, a descendant keeps
    stdout open. `proc.wait()` succeeds, so a wait on the pipes with no deadline would
    hang far past the timeout. `subprocess.run(timeout=...)` bounded this case."""
    code = (
        "import subprocess, sys; "
        "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
        "print('parent exiting')"
    )
    started = time.monotonic()
    result = run_streaming(python(code), label="t", timeout=2)

    assert time.monotonic() - started < 20
    assert result.timed_out
    assert not result.ok
    assert result.returncode is None
    assert "parent exiting" in result.stdout
    assert result.failure_reason.startswith("timed out after 2s")


def test_env_is_passed_through_and_python_children_are_unbuffered():
    result = run_streaming(
        python("import os; print(os.environ['MINIO_ENDPOINT'], os.environ['PYTHONUNBUFFERED'])"),
        label="t",
        timeout=30,
        env={**os.environ, "MINIO_ENDPOINT": "http://minio:9000"},
    )

    assert result.stdout == "http://minio:9000 1"


def test_a_missing_program_raises_file_not_found_like_subprocess_run():
    with pytest.raises(FileNotFoundError):
        run_streaming(["definitely-not-a-real-program-xyz"], label="t", timeout=5)


def test_no_dag_runs_a_subprocess_without_the_streaming_runner():
    """Tripwire: a new DAG copying the old `subprocess.run(capture_output=True)`
    pattern would bring back output that appears only at exit and vanishes on timeout."""
    dags_dir = Path(__file__).resolve().parent.parent / "dags"
    offenders = [
        path.name
        for path in dags_dir.glob("*.py")
        if "subprocess.run(" in path.read_text(encoding="utf-8")
    ]
    assert offenders == [], f"Use utils.subprocess_runner.run_streaming in: {offenders}"


def test_format_failures_puts_each_date_and_its_cause_on_its_own_line():
    message = format_failures(
        "Silver transform",
        {
            "2026-12-10": "org.apache.iceberg.exceptions.ValidationException: Found conflicting files",
            "2026-12-12": "timed out after 600s",
        },
        14,
    )

    assert message == (
        "Silver transform failed for 2 of 14 date(s):\n"
        "  2026-12-10: org.apache.iceberg.exceptions.ValidationException: Found conflicting files\n"
        "  2026-12-12: timed out after 600s"
    )

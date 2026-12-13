"""Run a Spark or dbt subprocess so its output reaches the Airflow task log intact.

Every transform DAG used to call `subprocess.run(capture_output=True)` and log the
child's output afterwards, in one block. That hid failures in three ways:

- Nothing appeared while the child ran. A 107-date catch-up showed no Spark output
  until each date's process had exited.
- A timeout threw the output away. `TimeoutExpired` was logged as "timed out" and the
  partial output, the part that would say *why*, was never written.
- The cause was buried. stderr was one WARNING blob of mostly routine Spark chatter, and
  the final error only listed failed dates. On 2026-12-13 the real error
  (`ValidationException: Found conflicting files`) sat at line 1236 of ~1600 (I31).

`run_streaming` logs each line as it arrives, keeps whatever was captured on a timeout,
logs error-looking lines at ERROR, and returns a one-line `failure_reason` that callers
put in their final exception. The full stdout/stderr are still returned for callers
that parse them (the Bronze history backfill reads its plan from stdout).
"""

from __future__ import annotations

import logging
import os
import re
import signal
import subprocess
import threading
import time
from dataclasses import dataclass, field
from typing import IO

logger = logging.getLogger(__name__)

# A line that looks like an error worth surfacing. Case-sensitive on purpose: lowercase
# "error" shows up in routine Spark INFO lines. `(?!=)` skips dbt's summary counters
# ("ERROR=0", "FAIL=0"), which are not errors.
ERROR_LINE = re.compile(
    r"Traceback \(most recent call last\)"
    r"|\b[\w.$]*(?:Exception|Error)\b(?!=)"
    r"|\bERROR\b(?!=)"
    r"|\bFAIL\b(?!=)"
    r"|Failure in test"
)

# An exception line that carries its message, e.g.
# "org.apache.iceberg.exceptions.ValidationException: Found conflicting files ...".
# This is what a reader wants in a one-line failure summary.
EXCEPTION_WITH_MESSAGE = re.compile(r"[\w.$]*(?:Exception|Error): \S")

# Py4J wraps every Java failure in "Py4JJavaError: An error occurred while calling
# o60.sql." The Java exception on the next line is the useful one.
WRAPPER_EXCEPTIONS = ("Py4JJavaError",)

MAX_REASON_CHARS = 300

# After a kill, how long to wait for the output pipes to close. A grandchild (Spark's
# JVM) can hold them open; we would rather lose a few trailing lines than hang the task.
PIPE_DRAIN_SECONDS = 10


@dataclass
class SubprocessResult:
    """What a child process did, with its output kept even when it was killed."""

    returncode: int | None
    stdout: str
    stderr: str
    timed_out: bool
    timeout_seconds: float
    error_lines: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.timed_out and self.returncode == 0

    @property
    def failure_reason(self) -> str:
        """One line saying why it failed, for the task's final exception."""
        if self.ok:
            return ""
        prefix = f"timed out after {self.timeout_seconds:g}s" if self.timed_out else ""
        cause = _pick_cause(self.error_lines)
        if not cause and not self.timed_out:
            cause = f"exit code {self.returncode}, no error line in output"
        return "; ".join(part for part in (prefix, cause) if part)


def _pick_cause(error_lines: list[str]) -> str:
    """Prefer an exception with a message, skipping Py4J's generic wrapper."""
    for line in error_lines:
        if EXCEPTION_WITH_MESSAGE.search(line) and not any(
            wrapper in line for wrapper in WRAPPER_EXCEPTIONS
        ):
            return _shorten(line)
    for line in error_lines:
        if not line.startswith("Traceback"):
            return _shorten(line)
    return ""


def _shorten(line: str) -> str:
    line = line.strip().lstrip(": ").strip()
    if len(line) > MAX_REASON_CHARS:
        line = line[: MAX_REASON_CHARS - 3] + "..."
    return line


def _pump(stream: IO[str], label: str, name: str, sink: list[str], errors: list[str]) -> None:
    """Log each line of one pipe as it arrives and keep a copy."""
    for raw in stream:
        line = raw.rstrip("\n")
        sink.append(line)
        if ERROR_LINE.search(line):
            errors.append(line)
            logger.error("[%s %s] %s", label, name, line)
        else:
            logger.info("[%s %s] %s", label, name, line)
    stream.close()


def _kill(proc: subprocess.Popen) -> None:
    """Kill the child and anything it started (Spark forks a JVM)."""
    try:
        if hasattr(os, "killpg"):
            os.killpg(proc.pid, signal.SIGKILL)
        else:  # pragma: no cover - Windows, outside the Airflow container
            proc.kill()
    except ProcessLookupError:
        pass


def run_streaming(
    cmd: list[str],
    *,
    label: str,
    timeout: float,
    env: dict[str, str] | None = None,
) -> SubprocessResult:
    """Run `cmd`, logging its output line by line, and return what happened.

    `label` prefixes every logged line (e.g. "silver_transform 2026-12-10"), so lines
    from several dates in one task log can be told apart.

    Raises FileNotFoundError, like `subprocess.run`, when the program does not exist.
    """
    child_env = dict(os.environ if env is None else env)
    # Python children block-buffer stdout when it is a pipe; without this a Spark job's
    # own log lines would still arrive in one lump at exit.
    child_env["PYTHONUNBUFFERED"] = "1"

    proc = subprocess.Popen(
        cmd,
        env=child_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
        # Own process group, so a timeout can kill the JVM grandchild too.
        start_new_session=hasattr(os, "killpg"),
    )

    stdout_lines: list[str] = []
    stderr_lines: list[str] = []
    error_lines: list[str] = []
    pumps = [
        threading.Thread(
            target=_pump,
            args=(proc.stdout, label, "stdout", stdout_lines, error_lines),
            daemon=True,
        ),
        threading.Thread(
            target=_pump,
            args=(proc.stderr, label, "stderr", stderr_lines, error_lines),
            daemon=True,
        ),
    ]
    for pump in pumps:
        pump.start()

    # One deadline covers both the child *and* its output. The child can exit while a
    # descendant (a surviving Spark JVM) still holds stdout/stderr open; waiting for the
    # pipes without a deadline would then hang the task past its timeout, which
    # `subprocess.run(timeout=...)` never did.
    deadline = time.monotonic() + timeout
    timed_out = False
    try:
        proc.wait(timeout=timeout)
        for pump in pumps:
            pump.join(timeout=max(0.0, deadline - time.monotonic()))
        if any(pump.is_alive() for pump in pumps):
            timed_out = True
    except subprocess.TimeoutExpired:
        timed_out = True

    if timed_out:
        _kill(proc)
        proc.wait()
        for pump in pumps:
            pump.join(timeout=PIPE_DRAIN_SECONDS)

    result = SubprocessResult(
        returncode=None if timed_out else proc.returncode,
        stdout="\n".join(stdout_lines),
        stderr="\n".join(stderr_lines),
        timed_out=timed_out,
        timeout_seconds=timeout,
        error_lines=list(error_lines),
    )
    if not result.ok:
        logger.error("[%s] failed: %s", label, result.failure_reason)
    return result


def format_failures(what: str, failures: dict[str, str], total: int) -> str:
    """Final error for a per-date loop: one line per failed date with its cause.

    >>> format_failures("Silver transform", {"2026-12-10": "ValidationException: x"}, 14)
    'Silver transform failed for 1 of 14 date(s):\\n  2026-12-10: ValidationException: x'
    """
    lines = [f"{what} failed for {len(failures)} of {total} date(s):"]
    lines += [f"  {date}: {reason}" for date, reason in failures.items()]
    return "\n".join(lines)

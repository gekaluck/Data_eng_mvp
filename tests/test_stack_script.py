"""Regression tests for scripts/stack.ps1's docker wrapper (I34).

The wrapper was once an *advanced* PowerShell function (it had a [Parameter] attribute),
so PowerShell claimed any short flag that prefixes one of its common parameters:
`-d` bound to -Debug and `-v` to -Verbose, and docker never saw them. `stack.ps1 up` then
ran `docker compose up` attached and never reached the catch-up (D051).

These tests run the real Invoke-Docker from the script against a stub `docker` that
echoes its arguments, so they check what docker would actually receive.
"""

import re
import shutil
import subprocess
from pathlib import Path

import pytest

STACK_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "stack.ps1"
POWERSHELL = shutil.which("pwsh") or shutil.which("powershell")


def _invoke_docker_source() -> str:
    """The Invoke-Docker function exactly as it appears in stack.ps1."""
    text = STACK_SCRIPT.read_text(encoding="utf-8")
    match = re.search(r"^function Invoke-Docker \{\n.*?^\}", text, re.MULTILINE | re.DOTALL)
    assert match, "Invoke-Docker not found in scripts/stack.ps1"
    return match.group(0)


def _docker_receives(*words: str) -> str:
    """Call Invoke-Docker with literal words and return what the stub docker got."""
    script = "\n".join(
        [
            # A function named docker wins over docker.exe, so nothing real runs.
            "function docker { $global:LASTEXITCODE = 0; 'DOCKER ' + ($args -join ' ') }",
            _invoke_docker_source(),
            # Literal words, as the script writes them: splatting would hide the bug.
            "Invoke-Docker " + " ".join(words),
        ]
    )
    result = subprocess.run(
        [POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", script],
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    return result.stdout.strip()


@pytest.mark.skipif(POWERSHELL is None, reason="PowerShell is not installed")
@pytest.mark.parametrize(
    "words",
    [
        ("compose", "up", "-d"),
        ("compose", "down", "-v"),
        ("compose", "--profile", "serving", "up", "--detach", "--build", "superset"),
        ("compose", "exec", "-T", "airflow-scheduler", "python", "x.py"),
        ("compose", "logs", "--follow"),
    ],
)
def test_invoke_docker_passes_every_flag_through(words):
    assert _docker_receives(*words) == "DOCKER " + " ".join(words)


def test_invoke_docker_stays_a_plain_function():
    # A param() block or [CmdletBinding()] turns common parameters back on.
    source = _invoke_docker_source()
    assert "param(" not in source
    assert "CmdletBinding" not in source


def test_detaching_and_volume_flags_use_long_forms():
    text = STACK_SCRIPT.read_text(encoding="utf-8")
    calls = [line.strip() for line in text.splitlines() if "Invoke-Docker compose" in line]
    for call in calls:
        assert not re.search(r"\s-[dv](\s|$)", call), call
    assert any("up --detach" in call for call in calls)
    assert any("down --volumes" in call for call in calls)

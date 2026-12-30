"""The stack's services are for this computer only, and no login secret lives in the repo."""

import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
STACK_SCRIPT = REPO_ROOT / "scripts" / "stack.ps1"
# The Airflow container mounts tests/ but not the Compose file.
if not (REPO_ROOT / "docker-compose.yml").exists():
    pytest.skip("needs the repository root", allow_module_level=True)

POWERSHELL = shutil.which("pwsh") or shutil.which("powershell")


def _services() -> dict:
    text = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    return yaml.safe_load(text)["services"]


def test_every_published_port_is_bound_to_both_loopback_addresses():
    """Without an address, Docker publishes to the whole network. Without [::1], each
    `localhost` connection on Windows waits two seconds before it tries 127.0.0.1."""
    published = {name: s["ports"] for name, s in _services().items() if s.get("ports")}
    assert set(published) == {
        "minio",
        "airflow-webserver",
        "jupyter-lab",
        "trino",
        "superset",
    }
    for name, ports in published.items():
        ipv4 = {
            p.removeprefix("127.0.0.1:") for p in ports if p.startswith("127.0.0.1:")
        }
        ipv6 = {p.removeprefix("[::1]:") for p in ports if p.startswith("[::1]:")}
        assert len(ipv4) + len(ipv6) == len(ports), (
            f"{name} publishes beyond this computer"
        )
        assert ipv4 == ipv6, f"{name} needs both loopback addresses"


def test_jupyter_has_no_token_written_in_the_repository():
    jupyter = _services()["jupyter-lab"]
    # An empty --ServerApp.token turns the login off. An empty JUPYTER_TOKEN makes Jupyter
    # generate one instead, so the value may only arrive through the environment.
    assert "ServerApp.token" not in jupyter["command"]
    assert jupyter["environment"]["JUPYTER_TOKEN"] == "${JUPYTER_TOKEN:-}"
    example = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    assert re.search(r"^JUPYTER_TOKEN=$", example, re.MULTILINE)


def test_jupyter_keeps_the_default_origin_policy():
    command = _services()["jupyter-lab"]["command"]
    assert "allow_origin" not in command


def _run_initializer(
    tmp_path: Path, env_text: str, *, before: str = "", after: str = ""
) -> tuple[str, str]:
    """Run the script's real Initialize-EnvSecret on a copy of .env; return file and output."""
    text = STACK_SCRIPT.read_text(encoding="utf-8")
    match = re.search(
        r"^function Initialize-EnvSecret \{\n.*?^\}", text, re.MULTILINE | re.DOTALL
    )
    assert match, "Initialize-EnvSecret not found in scripts/stack.ps1"
    env_file = tmp_path / ".env"
    env_file.write_text(env_text, encoding="utf-8")
    script = f"""
$ErrorActionPreference = 'Stop'
$env:JUPYTER_TOKEN = $null
{match.group(0)}
{before}
Initialize-EnvSecret -EnvPath .env -Name JUPYTER_TOKEN
{after}
"""
    result = subprocess.run(
        [POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    return env_file.read_text(encoding="utf-8"), result.stdout


@pytest.mark.skipif(POWERSHELL is None, reason="PowerShell is not installed")
@pytest.mark.parametrize("env_text", ["A=1\nJUPYTER_TOKEN=\nB=2\n", "A=1\nB=2\n"])
def test_lab_generates_a_missing_token_without_printing_it(tmp_path, env_text):
    saved, output = _run_initializer(tmp_path, env_text)
    token = re.search(r"^JUPYTER_TOKEN=(\S+)$", saved, re.MULTILINE).group(1)
    assert len(token) >= 32
    assert token not in output
    assert "A=1" in saved and "B=2" in saved


@pytest.mark.skipif(POWERSHELL is None, reason="PowerShell is not installed")
def test_lab_keeps_a_token_that_is_already_set(tmp_path):
    saved, _ = _run_initializer(tmp_path, "JUPYTER_TOKEN=already-chosen\n")
    assert saved == "JUPYTER_TOKEN=already-chosen\n"


@pytest.mark.skipif(POWERSHELL is None, reason="PowerShell is not installed")
def test_clearing_the_file_rotates_the_token_in_the_same_shell(tmp_path):
    _run_initializer(
        tmp_path,
        "JUPYTER_TOKEN=\n",
        after="""
$first = Get-Content -LiteralPath .env
Set-Content -LiteralPath .env -Value 'JUPYTER_TOKEN='
Initialize-EnvSecret -EnvPath .env -Name JUPYTER_TOKEN
$second = Get-Content -LiteralPath .env
if ($second -eq $first -or $second -eq 'JUPYTER_TOKEN=') { throw 'Token did not rotate' }
if ($env:JUPYTER_TOKEN) { throw 'Generated token persisted in this shell' }
""",
    )


@pytest.mark.skipif(POWERSHELL is None, reason="PowerShell is not installed")
def test_explicit_shell_override_stays_out_of_the_file(tmp_path):
    saved, output = _run_initializer(
        tmp_path,
        "JUPYTER_TOKEN=\n",
        before="$env:JUPYTER_TOKEN = 'provided-by-operator'",
        after="if ($env:JUPYTER_TOKEN -ne 'provided-by-operator') { throw 'Override changed' }",
    )
    assert saved == "JUPYTER_TOKEN=\n"
    assert "provided-by-operator" not in output

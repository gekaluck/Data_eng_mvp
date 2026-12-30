param(
    [ValidateSet("up", "down", "restart", "status", "logs", "superset", "lab", "coverage")]
    [string]$Command = "up",

    [switch]$Rebuild,
    [switch]$FollowLogs,
    [switch]$Volumes,
    # up: skip the catch-up run that normally starts once Airflow is ready (D051).
    [switch]$NoCatchUp,
    # up: follow the catch-up run to the end, then print per-layer coverage.
    [switch]$Wait
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

# Jupyter ("tools") and Superset ("serving") are opt-in profiles (D067): `up` never starts
# them. Every command that stops or inspects the stack names both profiles, because Compose
# leaves a running profiled service out of `down` and `logs` unless its profile is named
# (`ps` lists it either way); a bare `compose down` left Superset running on its own (I44).
$OptInProfiles = @("--profile", "serving", "--profile", "tools")

function Assert-CommandExists {
    param([string]$Name)

    if (-not (Get-Command $Name -ErrorAction SilentlyContinue)) {
        throw "Required command '$Name' was not found on PATH."
    }
}

# Deliberately a plain function with no param() block (I34). A [Parameter] attribute makes
# it an advanced function, which accepts PowerShell's common parameters, and then a short
# docker flag that is a prefix of one is taken by PowerShell instead of passed on:
# `-d` became -Debug (so `compose up -d` ran attached) and `-v` became -Verbose (so
# `compose down -v` kept the volumes). A plain function passes every word through in $args.
# Calls below also use long flags (--detach, --volumes, --follow) as a second guard.
function Invoke-Docker {
    & docker @args
    if ($LASTEXITCODE -ne 0) {
        throw "docker $($args -join ' ') failed with exit code $LASTEXITCODE."
    }
}

function Assert-EnvFileReady {
    param([string]$EnvPath)

    if (-not (Test-Path $EnvPath)) {
        if (-not (Test-Path ".env.example")) {
            throw ".env is missing and .env.example was not found."
        }

        Copy-Item ".env.example" ".env"
        Write-Host "Created .env from .env.example."
        Write-Host "Update the placeholder values in .env, then rerun this script."
        throw "Stopping because .env was just created from template."
    }

    $content = Get-Content $EnvPath -Raw
    if ($content.Contains("REPLACE_WITH_")) {
        throw ".env still contains REPLACE_WITH_ placeholder values. Update .env and rerun."
    }
}

function Test-AirflowImageExists {
    & docker image inspect data-eng-mvp-airflow:latest *> $null
    return ($LASTEXITCODE -eq 0)
}

function Assert-SupersetEnvReady {
    param([string]$EnvPath)

    $required = @(
        "SUPERSET_SECRET_KEY",
        "SUPERSET_ADMIN_PASSWORD"
    )
    $lines = Get-Content $EnvPath
    $missing = @()

    foreach ($name in $required) {
        $processValue = [Environment]::GetEnvironmentVariable($name)
        $envLine = $lines | Where-Object { $_ -match "^$([regex]::Escape($name))=" } | Select-Object -First 1
        $fileValue = if ($envLine) { ($envLine -split "=", 2)[1].Trim() } else { "" }
        $value = if ($processValue) { $processValue } else { $fileValue }

        if (-not $value -or $value.Contains("REPLACE_WITH_")) {
            $missing += $name
        }
    }

    if ($missing.Count -gt 0) {
        throw "Superset configuration is missing or still placeholder-valued: $($missing -join ', '). Update .env and rerun."
    }
}

# Fills in a random value for $Name when .env has none. Never prints the value.
function Initialize-EnvSecret {
    param([string]$EnvPath, [string]$Name)

    $processValue = [Environment]::GetEnvironmentVariable($Name)
    if ($processValue -and -not $processValue.Contains("REPLACE_WITH_")) {
        return
    }

    $lines = [System.Collections.Generic.List[string]]::new()
    $lines.AddRange([string[]](Get-Content -LiteralPath $EnvPath))
    $secretIndex = -1
    $fileValue = ""

    for ($index = 0; $index -lt $lines.Count; $index++) {
        if ($lines[$index] -match "^$([regex]::Escape($Name))=") {
            $secretIndex = $index
            $fileValue = ($lines[$index] -split "=", 2)[1].Trim()
            break
        }
    }

    if ($fileValue -and -not $fileValue.Contains("REPLACE_WITH_")) {
        return
    }

    $bytes = New-Object byte[] 64
    $generator = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try {
        $generator.GetBytes($bytes)
    } finally {
        $generator.Dispose()
    }
    $secret = [Convert]::ToBase64String($bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')
    $secretLine = "$Name=$secret"

    if ($secretIndex -ge 0) {
        $lines[$secretIndex] = $secretLine
    } else {
        if ($lines.Count -gt 0 -and $lines[$lines.Count - 1] -ne "") {
            $lines.Add("")
        }
        $lines.Add($secretLine)
    }

    $utf8WithoutBom = New-Object System.Text.UTF8Encoding($false)
    [System.IO.File]::WriteAllLines((Resolve-Path $EnvPath), $lines, $utf8WithoutBom)
    # Compose reads .env. Exporting this value would shadow later edits in this shell.
    Write-Host "Generated $Name and saved it to .env."
}

function Show-ServiceUrls {
    Write-Host ""
    Write-Host "Local services:"
    Write-Host "  Airflow:     http://localhost:8080"
    Write-Host "  MinIO:       http://localhost:9001"
    Write-Host "  Trino:       http://localhost:8081"
    Write-Host "  JupyterLab:  http://localhost:8888 (opt-in: .\scripts\stack.ps1 lab)"
    Write-Host "  Superset:    http://localhost:8088 (opt-in: .\scripts\stack.ps1 superset)"
    Write-Host ""
    Write-Host "Useful commands:"
    Write-Host "  .\scripts\stack.ps1 coverage   (how far each layer has caught up)"
    Write-Host "  .\scripts\stack.ps1 status"
    Write-Host "  .\scripts\stack.ps1 logs"
    Write-Host "  .\scripts\stack.ps1 down"
}

function Initialize-StackCommand {
    Assert-CommandExists -Name "docker"
    Invoke-Docker compose version | Out-Null
    Invoke-Docker info | Out-Null
}

function Wait-SchedulerHealthy {
    param([int]$TimeoutSeconds = 300)

    $containerId = (& docker compose ps -q airflow-scheduler)
    if (-not $containerId) {
        throw "airflow-scheduler is not running."
    }

    Write-Host "Waiting for the Airflow scheduler to report healthy..."
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $health = & docker inspect --format "{{.State.Health.Status}}" $containerId
        if ($health -eq "healthy") {
            return
        }
        Start-Sleep -Seconds 5
    }
    throw "airflow-scheduler was not healthy after $TimeoutSeconds seconds. Check: docker compose logs airflow-scheduler"
}

function Start-CatchUp {
    param([datetime]$SinceUtc)

    # The orchestrator syncs new captures and retries every captured date a layer is
    # missing (D051), so starting one run is the whole catch-up; there is no window to pick.
    Wait-SchedulerHealthy
    $catchUpArgs = @(
        "compose", "exec", "-T", "airflow-scheduler",
        "python", "/opt/airflow/scripts/catch_up.py",
        "--since", $SinceUtc.ToString("yyyy-MM-ddTHH:mm:ssZ")
    )
    if ($Wait) {
        $catchUpArgs += "--wait"
    }

    & docker @catchUpArgs
    if ($LASTEXITCODE -ne 0) {
        throw "The catch-up did not finish cleanly (exit code $LASTEXITCODE). See the output above and the run in the Airflow UI."
    }
    if (-not $Wait) {
        Write-Host "It runs in the background. Check progress with: .\scripts\stack.ps1 coverage"
    }
}

function Show-Coverage {
    Invoke-Docker compose exec -T airflow-scheduler python /opt/airflow/scripts/coverage_report.py
}

function Start-Stack {
    Assert-EnvFileReady -EnvPath ".env"
    $startedUtc = (Get-Date).ToUniversalTime()

    if ($Rebuild -or -not (Test-AirflowImageExists)) {
        Write-Host "Building project images..."
        Invoke-Docker compose build
    } else {
        Write-Host "Using existing image data-eng-mvp-airflow:latest (pass -Rebuild to rebuild)."
    }

    Write-Host "Starting services..."
    Invoke-Docker compose up --detach

    Write-Host ""
    Write-Host "Current service status:"
    Invoke-Docker compose ps
    Show-ServiceUrls

    if (-not $NoCatchUp) {
        Start-CatchUp -SinceUtc $startedUtc
    }

    if ($FollowLogs) {
        Invoke-Docker compose logs --follow
    }
}

function Start-Superset {
    Assert-EnvFileReady -EnvPath ".env"
    Initialize-EnvSecret -EnvPath ".env" -Name "SUPERSET_SECRET_KEY"
    Assert-SupersetEnvReady -EnvPath ".env"

    Write-Host "Building and starting the Superset serving profile..."
    Invoke-Docker compose --profile serving up --detach --build superset
    Invoke-Docker compose --profile serving ps
    Write-Host ""
    Write-Host "Superset: http://localhost:8088"
}

function Start-Lab {
    Assert-EnvFileReady -EnvPath ".env"
    Initialize-EnvSecret -EnvPath ".env" -Name "JUPYTER_TOKEN"

    Write-Host "Starting JupyterLab (tools profile)..."
    Invoke-Docker compose --profile tools up --detach jupyter-lab
    Write-Host ""
    $source = if ($env:JUPYTER_TOKEN) { "the shell" } else { ".env" }
    Write-Host "JupyterLab: http://localhost:8888 (token: JUPYTER_TOKEN from $source)"
}

function Stop-Stack {
    # Names the opt-in profiles so Jupyter and Superset stop too (I44).
    if ($Volumes) {
        Write-Host "Stopping services and deleting Docker volumes..."
        Invoke-Docker compose @OptInProfiles down --volumes
        return
    }

    Write-Host "Stopping services. Docker volumes are preserved."
    Invoke-Docker compose @OptInProfiles down
}

function Restart-Stack {
    Stop-Stack
    Start-Stack
}

function Show-Status {
    Invoke-Docker compose @OptInProfiles ps
    Show-ServiceUrls
}

function Show-Logs {
    Invoke-Docker compose @OptInProfiles logs --follow
}

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$repoRoot = Split-Path -Parent $scriptDir

Push-Location $repoRoot
try {
    Initialize-StackCommand

    if ($Volumes -and $Command -ne "down") {
        throw "-Volumes can only be used with the down command."
    }

    switch ($Command) {
        "up" { Start-Stack }
        "down" { Stop-Stack }
        "restart" { Restart-Stack }
        "status" { Show-Status }
        "logs" { Show-Logs }
        "superset" { Start-Superset }
        "lab" { Start-Lab }
        "coverage" { Show-Coverage }
    }
}
finally {
    Pop-Location
}

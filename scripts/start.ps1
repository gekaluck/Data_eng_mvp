param(
    [switch]$Rebuild,
    [switch]$FollowLogs,
    [switch]$NoCatchUp,
    [switch]$Wait
)

$scriptPath = Join-Path $PSScriptRoot "stack.ps1"
& $scriptPath up -Rebuild:$Rebuild -FollowLogs:$FollowLogs -NoCatchUp:$NoCatchUp -Wait:$Wait

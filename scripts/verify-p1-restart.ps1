<#
.SYNOPSIS
Opt-in local isolated verification helper for P1-1 consumer crash/restart recovery.
Never executed in GitHub Actions CI and never calls paid cloud APIs.

.DESCRIPTION
Runs the two-JVM isolated crash/recovery verification suite (pass, fail-rewrite-pass,
kill-in-critic, changed-context, duplicate-then-new-revision) and optionally prints
local Docker infrastructure readiness (MySQL / Redis / RocketMQ) for manual broker-kill drills.
#>
param(
    [switch]$CheckDocker
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $PSScriptRoot
$serverDir = Join-Path $repoRoot "server"

Write-Host "[P1-1] Running isolated two-JVM consumer crash/restart verification (0 cloud API calls)..."
Push-Location $serverDir
try {
    & .\mvnw.cmd test "-Dtest=IsolatedConsumerRestartTest"
    if ($LASTEXITCODE -ne 0) {
        throw "IsolatedConsumerRestartTest failed with exit code $LASTEXITCODE"
    }
} finally {
    Pop-Location
}

$artifactDir = Join-Path $serverDir "target\p1-restart"
if (Test-Path $artifactDir) {
    Write-Host "[P1-1] Generated isolated restart timeline artifacts:"
    Get-ChildItem $artifactDir -Filter "*.json" | ForEach-Object {
        Write-Host "  - $($_.FullName) ($($_.Length) bytes)"
    }
}

if ($CheckDocker) {
    Write-Host "[P1-1] Checking local Docker dependency health (MySQL / Redis / RocketMQ)..."
    docker ps --format "table {{.Names}}`t{{.Status}}`t{{.Ports}}"
}

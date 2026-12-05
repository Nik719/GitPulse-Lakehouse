<#
  GitPulse Lakehouse on Windows via Docker Desktop.

  Usage (from the project folder, in PowerShell):
    .\scripts\run_windows.ps1                 # offline demo on synthetic data
    .\scripts\run_windows.ps1 -Month 2025-01  # a real month of GH Archive
    .\scripts\run_windows.ps1 -Month 2025-01 -Hours "0,6,12,18"   # 4 hours/day sample
#>
param(
  [string]$Month = "",
  [string]$Hours = "all",
  [int]$Days = 10
)
$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
  Write-Error "Docker Desktop is not installed or not on PATH: https://www.docker.com/products/docker-desktop/"
}
New-Item -ItemType Directory -Force -Path data, lake, docs | Out-Null

docker compose build
if ($Month) {
  docker compose run --rm gitpulse run-all --month $Month --hours $Hours
} else {
  docker compose run --rm gitpulse run-all --sample --days $Days
}
docker compose run --rm gitpulse report
Write-Host "`nDone. Gold tables: lake\gold\gitpulse.duckdb   Benchmarks: docs\BENCHMARKS.md"

# scripts/run_simulator.ps1
# Purpose: Create venv (once), install deps, run outdoor simulator.
# Student note:
# - We keep this script idempotent: re-running will not reinstall unless needed.
# - Use fail-fast to catch errors early.

$ErrorActionPreference = "Stop"

$repoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
Set-Location $repoRoot

$venvPath = Join-Path $repoRoot ".venv"
$pyExe = Join-Path $venvPath "Scripts\python.exe"
$pipExe = Join-Path $venvPath "Scripts\pip.exe"

# 1) Create venv if missing
if (-not (Test-Path $pyExe)) {
  Write-Host "[Simulator] Creating venv at $venvPath"
  python -m venv $venvPath
}

# 2) Install requirements
Write-Host "[Simulator] Installing requirements..."
& $pipExe install -r (Join-Path $repoRoot "simulator\requirements.txt") | Out-Host

# 3) Run simulator
Write-Host "[Simulator] Running outdoor simulator..."
& $pyExe (Join-Path $repoRoot "simulator\src\simulate_outdoor.py") `
  --bootstrap "localhost:9092" `
  --topic "mobility.outdoor.raw.v1" `
  --geojson (Join-Path $repoRoot "data\reference\outdoor\nav_academy_walkways.geojson") `
  --eps 300 `
  --devices 200 `
  --late-rate 0.03 `
  --late-max-sec 120 `
  --hotspot-rate 0.55 `
  --hotspot-k 20 `
  --hotspot-rotate-sec 30 `
  --debug-every 0

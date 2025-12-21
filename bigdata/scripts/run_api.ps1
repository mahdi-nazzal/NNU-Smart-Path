$ErrorActionPreference = "Stop"

$env:MONGO_URI = "mongodb://root:rootpass@localhost:27018/?authSource=admin"
$env:MONGO_DB  = "smartpath"
$env:API_PORT  = "8088"

# venv (recommended)
if (!(Test-Path ".\.venv")) {
  python -m venv .venv
}

. .\.venv\Scripts\Activate.ps1

pip install -r services/api/requirements.txt

python -m uvicorn services.api.app.main:app --host 0.0.0.0 --port $env:API_PORT --reload

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
& (Join-Path $root ".venv\Scripts\python.exe") -m streamlit run (Join-Path $root "dashboard\app.py") --server.headless true @args

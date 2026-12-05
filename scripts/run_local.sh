#!/usr/bin/env bash
# Run on Linux / macOS / WSL2 without Docker (needs Python 3.10+ and Java 17).
set -euo pipefail
cd "$(dirname "$0")/.."
python3 -m venv .venv
. .venv/bin/activate
pip install -q -r requirements.txt
export PYTHONPATH=src
if [[ "${1:-}" =~ ^[0-9]{4}-[0-9]{2}$ ]]; then
  python -m gitpulse run-all --month "$1" --hours "${2:-all}"
else
  python -m gitpulse run-all --sample --days 10
fi
python -m gitpulse report

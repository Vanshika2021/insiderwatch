#!/usr/bin/env bash
# One command: set up a local virtualenv (first run only) and start the InsiderWatch dashboard.
#   dashboard/run.sh                  # reads dashboard/data/ (from fetch_export.sh)
#   IW_DASH_DATA=/path/to/export dashboard/run.sh
#   IW_BACKEND=mongo dashboard/run.sh # after python dashboard/load_mongo.py
set -euo pipefail
cd "$(dirname "$0")"
if [ ! -x .venv/bin/streamlit ]; then
  python3 -m venv .venv
  .venv/bin/pip install -q --upgrade pip
  .venv/bin/pip install -q -r requirements.txt
fi
exec .venv/bin/streamlit run app.py --server.port "${PORT:-8501}" "$@"

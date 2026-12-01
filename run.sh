#!/usr/bin/env bash
# Starts the dashboard, which launches the three MPI nodes itself:
# rank0=Sender (Comp A), rank1=Filter (Comp B), rank2=Receiver (Comp C).
# Usage: ./run.sh [WORKERS]     e.g. ./run.sh 2   (default 4)
# Other settings via environment, e.g.:  MESSAGES=0 FIRE_INTERVAL=0.3 ./run.sh
# Press Ctrl+Q (or Ctrl+C) to quit.
cd "$(dirname "$0")"
[ -n "$1" ] && export FILTER_WORKERS="$1"
exec uv run python sim/dashboard.py

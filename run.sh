#!/usr/bin/env bash
# Open server, client, and receiver in three terminals.
# Usage: ./run.sh [server args...]   e.g. ./run.sh --threads 4
# Runs via `uv run` (deps from pyproject.toml).
# Set RANKS=N to run the server under `mpirun -n N`.
cd "$(dirname "$(readlink -f "$0")")" || exit 1

TERM_CMD=${TERMINAL:-xdg-terminal-exec}
SERVER="uv run python server.py $*"
[ -n "$RANKS" ] && SERVER="mpirun -n $RANKS $SERVER"

open() { # title, command
    "$TERM_CMD" bash -c "printf '\033]0;%s\007' '$1'; $2; echo; read -rp 'Exited. Press Enter to close.'" &
}

open server "$SERVER"
sleep 2 # let the server start listening
open client "uv run python client.py"
open receiver "uv run python receiver.py"
wait

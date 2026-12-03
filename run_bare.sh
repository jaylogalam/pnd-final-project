#!/usr/bin/env bash
# Open server_bare.py, client.py and receiver.py in three terminals.
# Usage: ./run_bare.sh [SLOWDOWN] [server args...]   e.g. ./run_bare.sh 50
# SLOWDOWN is the artificial delay per word in percent (0-100, default 50).
cd "$(dirname "$(readlink -f "$0")")" || exit 1

SLOWDOWN=${1:-50}
shift $(( $# < 1 ? $# : 1 ))

TERM_CMD=${TERMINAL:-xdg-terminal-exec}
SERVER="uv run python server_bare.py --slowdown $SLOWDOWN $*"

open() { # title, command
    "$TERM_CMD" bash -c "printf '\033]0;%s\007' '$1'; $2; echo; read -rp 'Exited. Press Enter to close.'" &
}

open "server (bare)" "$SERVER"
sleep 2 # let the server start listening
open client "uv run python client.py"
open receiver "uv run python receiver.py"
wait

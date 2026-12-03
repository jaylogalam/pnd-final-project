#!/usr/bin/env bash
# Open server, client, and receiver in three terminals.
# Usage: ./run.sh [RANKS] [THREADS] [SLOWDOWN] [BASE_TIME] [server args...]
#        e.g. ./run.sh 1 1 50          (note the Time it prints)
#             ./run.sh 4 4 50 1.6      (speedup/efficiency vs. that 1 x 1 time)
# The server runs as `mpiexec -n RANKS` (default 1) with THREADS OpenMP threads per
# rank (default 1) and SLOWDOWN percent artificial delay (0-100, default 50);
# BASE_TIME (seconds of your own 1 x 1 run) is optional and enables speedup/efficiency;
# programs run via `uv run`.
cd "$(dirname "$(readlink -f "$0")")" || exit 1

RANKS=${1:-1}
THREADS=${2:-1}
SLOWDOWN=${3:-50}
BASE=${4:+--base-time $4}
shift $(( $# < 4 ? $# : 4 ))

TERM_CMD=${TERMINAL:-xdg-terminal-exec}
SERVER="mpiexec -n $RANKS uv run python server.py --threads $THREADS --slowdown $SLOWDOWN $BASE $*"

open() { # title, command
    "$TERM_CMD" bash -c "printf '\033]0;%s\007' '$1'; $2; echo; read -rp 'Exited. Press Enter to close.'" &
}

open server "$SERVER"
sleep 2 # let the server start listening
open client "uv run python client.py"
open receiver "uv run python receiver.py"
wait

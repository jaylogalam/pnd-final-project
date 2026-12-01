# Chat spam and profanity filter (mpi4py)

A live 3-column dashboard: messages fire continuously on the left, get checked in
parallel in the middle, and the clean output appears on the right.

| Rank | Node | File | Job |
|---|---|---|---|
| 0 | Comp A, Sender | `sim/sender.py` | Fires one chat message every `FIRE_INTERVAL` seconds |
| 1 | Comp B, Filter | `sim/filter_server.py` | Hands each message to a free worker process; blocks spam, masks bad words as `****`, logs counts, forwards clean messages |
| 2 | Comp C, Receiver | `sim/receiver.py` | Receives only clean messages |

`sim/dashboard.py` is the Textual UI. It is not an MPI node: it launches the three nodes with `mpirun`
and shows the events they report over a unix socket (display only).

`sim/chat_core.py` holds the banned words, spam patterns, filter logic and settings.

## Running

```
uv sync
./run.sh                         # fires forever; Ctrl+Q or Ctrl+C to stop
MESSAGES=100 ./run.sh            # stop after 100 messages and show a final summary
FIRE_INTERVAL=0.05 ./run.sh      # faster still
./run.sh 2                      # 1, 2, 3 or 4 (default) workers
```

Use a maximized terminal (about 150 columns or more). Press Ctrl+Q or Ctrl+C to quit; when a
run finishes, the final screen stays up until you press `q`.

| Variable | Default | Meaning |
|---|---|---|
| `MESSAGES` | 0 | Messages to fire; 0 = never ending (default) |
| `FIRE_INTERVAL` | 0.08 | Seconds between fired messages |
| `WORK_TIME` | 0.2 | Simulated seconds to check one message (randomized ±40%) |
| `FILTER_WORKERS` | 4 | Parallel worker processes in the Filter |

## Reading the dashboard

- **INPUT**: every fired message, newest at the bottom.
- **PROCESSING**: what each worker process (with its pid) is checking right now,
  messages waiting for a free worker, and the filter's decision log with reasons.
- **OUTPUT**: what the Receiver got: no spam, bad words replaced by `*`.
  Messages can arrive out of order because workers finish at different times.
- **Footer**: running totals; the filter's final log appears when the run ends.

Real regex checks take microseconds; `WORK_TIME` slows each check down so the
parallel work is visible.

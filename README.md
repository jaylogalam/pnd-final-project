# Chat spam and profanity filter

Three programs, each run in its own terminal (or on its own machine), talking over TCP:

```
client.py  ──▶  server.py  ──▶  receiver.py
           ◀──             ◀──
```

| File | Role |
|---|---|
| `client.py` | Client 1. Type chat messages; shows replies from the receiver |
| `server.py` | Every message goes through here: spam is blocked (the sender is told why), bad words are replaced with `****`, then the message is forwarded to the other side |
| `receiver.py` | Shows the filtered messages from the client and can reply; replies are filtered by the server too |

Client and receiver never talk directly; everything passes through the server.

## Parallel text processing

The server parallelizes the processing of each message's text, not the handling of
requests (messages are processed one at a time, in arrival order):

1. **MPI (mpi4py):** rank 0 splits the message's words into one chunk per rank and
   scatters them. Each chunk carries one look-ahead word so two-word spam
   (`free money`) spanning a chunk boundary is still found.
2. **OpenMP (omp4py):** each rank checks its chunk with a `parallel for` over `--threads`
   threads; every thread masks bad words and looks for spam in its words.
3. Rank 0 gathers the results, rebuilds the text and forwards it.

Rank 0 also runs the TCP side; the other ranks only process text. The server log shows
which rank and thread checked each word, e.g. `hell@r0t1  idiot@r1t0`, the time taken and
running filter totals.

On the free-threaded Python (3.15t) `server.py` restarts itself with `-Xgil=0`, because
importing mpi4py would otherwise switch the GIL back on and the OpenMP threads would run
one at a time.

## Running

Start the server first, then the other two in separate terminals:

```
uv sync
uv run mpirun -n 4 python server.py --threads 2    # 4 MPI ranks x 2 OpenMP threads
uv run python receiver.py
uv run python client.py
```

`uv run python server.py` runs the server as a single rank. Type a message and press
Enter. Ctrl+C quits any of them.

If the receiver isn't connected yet, the server holds the client's messages and delivers them
when it joins (and the other way round).

### Options

| Program | Option | Default | Meaning |
|---|---|---|---|
| server (mpirun) | `-n R` | 1 | MPI ranks the words are split across |
| server | `--threads T` | 2 | OpenMP threads per rank |
| server | `--work-time S` | 0.05 | Simulated seconds to check one word |
| server | `--host H` | 127.0.0.1 | Use `0.0.0.0` to accept connections from other machines |
| all | `--port P` | 5000 | TCP port |
| client, receiver | `--host H` | 127.0.0.1 | Server address |
| client, receiver | `--name NAME` | Client / Receiver | Name the other side sees |

Real regex checks take microseconds; `--work-time` slows each word's check down so the
parallelism is visible. Measured on a 20-word message:

| Ranks × threads | Time |
|---|---|
| 1 × 1 | 1.01s |
| 1 × 4 | 0.26s |
| 2 × 2 | 0.25s |
| 4 × 1 | 0.26s |
| 4 × 2 | 0.16s |

## Filter rules

In `server.py`: `BANNED_WORDS` (masked) and `SPAM_PATTERNS` (blocked: links, `free money`,
`buy now`, suspicious domains).

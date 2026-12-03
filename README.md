# Chat spam and profanity filter

Three programs, each run in its own terminal (or on its own machine), talking over TCP:

```
client.py  ──▶  server.py  ──▶  receiver.py
           ◀──             ◀──
```

| File          | Role                                                                                                                                                           |
| ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `client.py`   | Client 1. Type chat messages; shows replies from the receiver                                                                                                  |
| `server.py`   | Every message goes through here: spam is blocked (the sender is told why), bad words are replaced with `****`, then the message is forwarded to the other side |
| `receiver.py` | Shows the filtered messages from the client and can reply; replies are filtered by the server too                                                              |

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

Rank 0 also runs the TCP side; the other ranks only process text. For every message the
server log prints each step:

```
14:54:57 ── client -> receiver  Jaylo: "claim your free money now"
    [1 split]    5 words over 2 MPI rank(s): r0: claim your free   r1: money now
    [2 scatter]  comm.scatter sends each rank its words; look-ahead word for two-word spam: r0 +"money"
    [3 check]    omp parallel for, 2 thread(s) per rank, static schedule
                   rank  thread  word   time (from rank start)  result
                   r0    t0      claim  0.001s - 0.051s       ok
                   r0    t0      your   0.051s - 0.101s       ok
                   r0    t1      free   0.001s - 0.051s       SPAM "free money"
                   r1    t0      money  0.001s - 0.051s       ok
                   r1    t1      now    0.001s - 0.051s       ok
    [4 gather]   comm.gather collects the results on rank 0: r0 (pid 90274) 0.101s   r1 (pid 90275) 0.051s   | round trip 0.101s
    [5 combine]  BLOCKED (spam "free money"): message dropped
    [6 forward]  not forwarded; client told it was blocked   | totals: 1 blocked, 1 masked, 0 clean
```

Words with overlapping times on the same rank were checked at the same time by different
threads; each rank's times start from 0 when that rank begins its chunk.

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

```
pkill -f server.py; pkill -f prterun
```

### Options

| Program          | Option         | Default           | Meaning                                                                    |
| ---------------- | -------------- | ----------------- | -------------------------------------------------------------------------- |
| server (mpirun)  | `-n R`         | 1                 | MPI ranks the words are split across                                       |
| server           | `--threads T`  | 2                 | OpenMP threads per rank                                                    |
| server           | `--slowdown P` | 50                | Artificial delay per word in percent: 0 = real speed, 100 = 0.1 s per word |
| server           | `--host H`     | 127.0.0.1         | Use `0.0.0.0` to accept connections from other machines                    |
| all              | `--port P`     | 5000              | TCP port                                                                   |
| client, receiver | `--host H`     | 127.0.0.1         | Server address                                                             |
| client, receiver | `--name NAME`  | Client / Receiver | Name the other side sees                                                   |

## Filter rules

In `server.py`: `BANNED_WORDS` (masked) and `SPAM_PATTERNS` (blocked: links, `free money`,
`buy now`, suspicious domains).

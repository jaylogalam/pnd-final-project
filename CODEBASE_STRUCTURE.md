### How MPI is used

Every rank runs the same program (SPMD). Rank 0 also runs the TCP server; the other ranks
only check words. These functions carry the MPI logic:

| Function                      | MPI role                                                                  |
| ----------------------------- | ------------------------------------------------------------------------- |
| `main`                        | Splits the ranks: rank 0 runs the server, ranks above 0 enter `worker_loop` |
| `split_jobs`                  | Divides the words over the ranks, with one look-ahead word each           |
| `TextProcessor._run_round`    | `scatter` the jobs, check on every rank, `gather` the results on rank 0   |
| `TextProcessor.worker_loop`   | The same steps from the receiving side, for ranks above 0                 |
| `TextProcessor._start_round`  | Non-blocking barrier (`Ibarrier`) so all ranks start a round together     |
| `combine`                     | Merges the gathered results into one decision on rank 0                   |

Two more functions complete the picture:
- `check_chunk` is the per-rank work. MPI gives processes across ranks; the `@omp`
  `parallel for` inside it gives threads within each rank.
- `TextProcessor.stop_workers` scatters `None` to every rank so each `worker_loop` returns.

Flow for one message:

```mermaid
sequenceDiagram
    participant R0 as Rank 0 (filter)
    participant Rn as Ranks > 0 (worker_loop)
    R0->>R0: split_jobs
    R0->>Rn: _start_round (Ibarrier)
    R0->>Rn: scatter(jobs)
    par each rank
        R0->>R0: check_chunk (OpenMP threads)
    and
        Rn->>Rn: check_chunk (OpenMP threads)
    end
    Rn->>R0: gather(results)
    R0->>R0: combine
```

`ChatServer.mpi_thread` is a one-thread executor. It makes rank 0 issue all MPI calls from
one thread, one message at a time in arrival order, and keeps them out of the asyncio loop.

### Start-up

If Python is free-threaded (`Py_GIL_DISABLED`) and the GIL is on, the module replaces the
process with `python -Xgil=0 ...` via `os.execv` before importing anything else.
`mpi4py` would otherwise turn the GIL back on and the OpenMP threads would run one at a time.

### Constants

| Name            | Value / type                  | Description                                                       |
| --------------- | ----------------------------- | ----------------------------------------------------------------- |
| `PEER`          | `dict[str, str]`              | Maps a role to the role it talks to: client <-> receiver          |
| `MAX_WORK_TIME` | `0.1`                         | Seconds of artificial delay per word at `--slowdown 100`          |
| `BANNED_WORDS`  | `list[str]`                   | `damn crap idiot stupid trash loser noob hell fuck shit`          |
| `SPAM_PATTERNS` | `list[str]` (regex)           | URLs, `www.` links, `.xyz/.ru/.top/.click` domains, `free money/gift/nitro/followers`, `buy now`. Each match spans at most two words |
| `_WORD_RE`      | compiled regex                | Whole-word, case-insensitive match of any banned word             |
| `_SPAM_RE`      | compiled regex                | Case-insensitive match of any spam pattern                        |

### Functions

#### `check_word(words, i, work_time) -> (masked, found, spam)`

Checks `words[i]`.

| Parameter   | Description                                                           |
| ----------- | --------------------------------------------------------------------- |
| `words`     | List of words that includes the look-ahead word, if there is one      |
| `i`         | Index of the word to check                                            |
| `work_time` | Seconds to `time.sleep` first. `0` skips the sleep                    |

Returns a tuple:
- `masked`: the word with each banned word replaced by `*` of the same length.
- `found`: list of banned words found, lower-cased.
- `spam`: text of the spam match, or `None`.

The spam regex runs on `words[i] + " " + words[i + 1]`, or on `words[i]` alone when it is
the last element. This is how a two-word pattern such as `free money` is found.

#### `describe(checked) -> str`

Turns a `check_word` result into a short label: `SPAM "<match>"`,
`BANNED <words> -> <masked>`, or `ok`. Used only for the live trace.

#### `say(line)`

Writes one full line to stdout and flushes, so lines printed by different threads do not
interleave.

#### `check_chunk(chunk, count, threads, work_time, rank=0, live=False) -> (pid, seconds, results)`

Decorated with `@omp`. Runs on every MPI rank.

| Parameter   | Description                                                                 |
| ----------- | --------------------------------------------------------------------------- |
| `chunk`     | This rank's `count` words, followed by one look-ahead word when available   |
| `count`     | Number of words this rank is responsible for                                |
| `threads`   | OpenMP threads, passed as `num_threads(threads)`                            |
| `work_time` | Per-word delay, passed to `check_word`                                      |
| `rank`      | Rank number, used only in the live trace                                    |
| `live`      | If true, each thread prints a line when it starts and finishes each word    |

Loops `for i in range(count)` under `omp("parallel for num_threads(threads) schedule(static)
private(start, checked, thread)")`, so each thread gets a contiguous block of words.

Returns:
- `pid`: `os.getpid()` of the rank.
- `seconds`: time this rank spent, from the start of the call.
- `results`: list of `count` tuples `(masked, found, spam, thread, start, end)`, where
  `thread` is the OpenMP thread number and `start` / `end` are seconds since the call began.

#### `split_jobs(words, size) -> list[(chunk, count)]`

Rank 0. `n, r = divmod(len(words), size)`. Rank `i` gets `n + 1` words if `i < r`,
otherwise `n`. Each job is `(words[start : start + count + 1], count)`, so every job
includes the next word as a look-ahead.

#### `combine(results) -> (status, new_text, reason)`

Rank 0. Walks the gathered results in rank order and word order, collecting the masked
words, all banned words, and the distinct spam matches. Then decides:

| `status`    | Condition                | `new_text`            | `reason`                         |
| ----------- | ------------------------ | --------------------- | -------------------------------- |
| `"blocked"` | any spam match           | `None`                | `spam "<m1>", "<m2>"`            |
| `"masked"`  | no spam, banned word(s)  | masked words joined   | banned words, comma-separated    |
| `"clean"`   | nothing found            | masked words joined   | `""`                             |

#### `say_combined(status, new_text, reason)`

Live trace only. Prints the `[5 combine]` line.

#### `log(text)`

Prints `HH:MM:SS text` and flushes.

#### `parse_args() -> Namespace`

Parses the arguments below and exits with an error if `--slowdown` is outside 0 to 100.

| Argument      | Default     | Description                                                          |
| ------------- | ----------- | -------------------------------------------------------------------- |
| `--host`      | `127.0.0.1` | Address to listen on. `0.0.0.0` accepts other machines              |
| `--port`      | `5000`      | TCP port                                                             |
| `--threads`   | `2`         | OpenMP threads per MPI rank                                          |
| `--slowdown`  | `50`        | Delay per word in percent of `MAX_WORK_TIME`. Must be 0 to 100       |
| `--base-time` | none        | Seconds of a 1 x 1 run. Enables speedup and efficiency in the stats line |

#### `main()`

Calls `parse_args`, builds a `TextProcessor` with `live=True` and
`work_time = slowdown / 100 * MAX_WORK_TIME`, then:
- ranks above 0 call `TextProcessor.worker_loop()` and return;
- rank 0 builds a `ChatServer` and runs `asyncio.run(chat.serve(host, port))`.

On Ctrl+C rank 0 shuts down the executor, calls `stop_workers()`, and prints
`Filter log: <totals>`.

### Class `TextProcessor`

MPI side. Rank 0 calls `filter()`; every other rank sits in `worker_loop()`.

`__init__(comm, threads, work_time, base_time=None, live=False)`

| Attribute    | Description                                                     |
| ------------ | --------------------------------------------------------------- |
| `comm`       | MPI communicator (`MPI.COMM_WORLD`)                             |
| `threads`    | OpenMP threads per rank                                         |
| `work_time`  | Per-word delay in seconds                                       |
| `base_time`  | Optional 1 x 1 time for the stats line                          |
| `live`       | Print each step as it happens                                   |
| `size`       | Number of ranks, from `comm.Get_size()`                         |
| `last_time`  | Set by `filter()`: seconds of the last scatter, check, gather round |

#### `_start_round()`

Starts a non-blocking barrier (`comm.Ibarrier()`) and polls it every 2 ms with
`time.sleep`. Idle ranks therefore wait without spinning on a CPU core. All ranks call
it before each scatter.

#### `worker_loop()`

For ranks above 0. Ignores `SIGINT` (rank 0 decides when to stop), then repeats:
`_start_round()`, `comm.scatter(None, root=0)`, `check_chunk(*job, ...)`, `comm.gather(...)`.
Returns when the scattered job is `None`.

#### `stop_workers()`

Rank 0. Calls `_start_round()` and scatters `None` to every rank so each `worker_loop`
returns.

#### `_run_round(jobs) -> (results, seconds)`

Rank 0. `_start_round()`, `comm.scatter(jobs, root=0)`, rank 0 runs `check_chunk` on its own
job, then `comm.gather(...)`. Returns the gathered results and the elapsed time.

#### `_say_scatter(words, jobs)`, `_say_gather(results, mpi_time)`, `_say_stats(mpi_time)`

Live trace only. They print `[1 split]`, `[2 scatter]`, `[3 check]`; `[4 gather]`; and the
stats line (`R x T`, time, and speedup and efficiency when `base_time` is set). Speedup is
`base_time / time`, efficiency is `speedup / (size * threads)`.

#### `filter(text) -> (status, new_text, reason)`

Rank 0. Checks one message: `split_jobs`, then `_run_round`, then `combine`. Stores the
elapsed time in `last_time`. With `live`, it prints each step as it happens, ending with
`say_combined`.

### Class `ChatServer`

TCP side, run on rank 0 with `asyncio`.

`__init__(processor)`

| Attribute     | Description                                                               |
| ------------- | ------------------------------------------------------------------------- |
| `processor`   | The `TextProcessor`                                                       |
| `mpi_thread`  | `ThreadPoolExecutor(1)`. Runs `filter`, so one thread makes all MPI calls and messages are processed one at a time in arrival order |
| `writers`     | `role -> StreamWriter` for connected sides                                |
| `names`       | `role -> display name`. Defaults `"Client"`, `"Receiver"`                 |
| `pending`     | `role -> list` of objects held until that side connects                   |
| `counts`      | `{"blocked", "masked", "clean"}` totals                                   |

#### `send(role, obj) -> bool`

Writes `obj` as a JSON line to `writers[role]` and returns `True`. If that role is not
connected, appends `obj` to `pending[role]` and returns `False`.

#### `attach(role, writer, hello)`

Closes any older connection with the same role, registers `writer`, and sets `names[role]`
from the `name` field (falls back to the existing name).

#### `flush_pending(role)`

Sends and clears everything in `pending[role]`.

#### `detach(role, writer)`

Removes the writer if it is still the registered one, logs the disconnect, and closes the
socket.

#### `async read_hello(reader) -> dict | None`

Reads the first line. Returns the hello dict, or `None` if it is not valid JSON, lacks
`role`, or the role is not in `PEER`.

#### `async handle(reader, writer)`

Handles one connection: `read_hello` (closes the socket on `None`), `attach`,
`flush_pending`, then for each further line takes `text` (stripped) and, if non-empty,
awaits `process(role, text)`. On disconnect or invalid JSON it stops and calls `detach`.

#### `totals() -> str`

Returns `"N blocked, N masked, N clean"` from `counts`.

#### `forward_outcome(status, src, dst) -> str`

Text for the `[6 forward]` line: not forwarded (blocked), forwarded, or held because
`dst` is not connected.

#### `deliver(src, dst, name, status, new_text, reason)`

If `blocked`: sends the sender `{"type": "notice", "text": "message blocked: <reason>"}`.
Otherwise sends `{"type": "chat", "name": name, "text": new_text}` to `dst`. If that side is
not connected, the message is held and the sender gets a notice:
`<dst> is not connected; delivering when it joins`.

#### `async process(src, text)`

1. Runs `processor.filter(text)` on `mpi_thread` through `run_in_executor`.
2. Increments `counts[status]` and prints `[6 forward]` with `forward_outcome` and `totals`.
3. Calls `deliver`.

#### `async serve(host, port)`

Starts `asyncio.start_server(self.handle, host, port)`, logs the rank and thread counts,
and serves until cancelled.

---

## `server_bare.py`

Run: `python server_bare.py [--host H] [--port P] [--slowdown 0-100]`

Same wire format, rules and TCP behavior as `server.py`, with no MPI and no OpenMP. It does
not import `mpi4py` or `omp4py`.

Identical to `server.py`: `PEER`, `MAX_WORK_TIME`, `BANNED_WORDS`, `SPAM_PATTERNS`,
`_WORD_RE`, `_SPAM_RE`, `check_word`, `describe`, `log`, and the `ChatServer` methods `send`,
`attach`, `flush_pending`, `detach`, `read_hello`, `handle`, `totals`, `forward_outcome`,
`deliver` and `serve`.

Different:

#### `filter_text(text, work_time) -> (status, new_text, reason, trace)`

Replaces `TextProcessor.filter`. Splits the text into words and checks them one after
another in a plain loop, with no splitting or parallelism. Returns the same
`status`, `new_text` and `reason` as `TextProcessor.filter`, plus `trace`: a list of log
lines (`[1 split]`, `[2 check]` with each word's start and end time, `[stats]` for a
`1 x 1` run, `[3 combine]`).

#### `ChatServer.__init__(work_time)`

Takes the per-word delay instead of a processor. The executor is `self.worker`
(`ThreadPoolExecutor(1)`), so filtering runs off the event loop, one message at a time.

#### `ChatServer.process(src, text)`

Same flow as in `server.py`, but it calls `filter_text` and prints the returned `trace`
(indented, with `[4 forward]` appended) as one block.

#### `main()`

Arguments `--host`, `--port`, `--slowdown` as in `server.py`. There is no `--threads` or
`--base-time`.

---

## `client.py` and `receiver.py`

Both files have the same code except `ROLE` (`"client"` or `"receiver"`) and the module
docstring. The `--name` default is `ROLE.capitalize()`.

Run: `python client.py [--name NAME] [--host H] [--port P]` (same for `receiver.py`).

| Name          | Description                                                               |
| ------------- | ------------------------------------------------------------------------- |
| `ROLE`        | Role sent to the server in the first line                                 |
| `PROMPT`      | `"You: "`                                                                 |
| `last_sent`   | Global. Text of the last submitted line                                   |

#### `show(line)`

Prints `line` above the prompt without losing what is being typed. It moves to the start
of the line (`\r`), clears it (`\033[K`), prints `line`, then redraws `PROMPT` and the
text from `readline.get_line_buffer()`. If the buffer equals `last_sent` it is treated as
empty, because libedit keeps returning the submitted line until the next key.

#### `listen(sock)`

Runs on a daemon thread. For each JSON line from the server:
- `type == "chat"`: shows `<name>: <text>`.
- anything else: shows `[server] <text>`.

When the stream ends it shows `[server] connection closed` and calls
`_thread.interrupt_main()` to stop the input loop.

#### `parse_args() -> Namespace`

Defines `--name` (default `ROLE.capitalize()`), `--host` (default `127.0.0.1`) and `--port`
(default `5000`).

#### `connect(host, port) -> socket`

Opens the TCP connection with `socket.create_connection`. On failure exits with a message
telling the user to start the server first.

#### `send(sock, obj)`

Writes `json.dumps(obj) + "\n"` to the socket.

#### `chat_loop(sock)`

Loops on `input(PROMPT)`, sets `last_sent`, and sends each non-empty stripped line as
`{"text": line}`. Runs until Ctrl+C, EOF or a socket error.

#### `main()`

Calls `parse_args` and `connect`, sends `{"role": ROLE, "name": name}`, starts `listen` on a
daemon thread, then runs `chat_loop`. The socket is closed when the loop ends.

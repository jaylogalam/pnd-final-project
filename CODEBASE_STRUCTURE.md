# Codebase documentation

Reference for the code in this repository, file by file.

## Files

| File                       | Purpose                                                              |
| -------------------------- | -------------------------------------------------------------------- |
| `server.py`                | Chat server. Filters each message in parallel with MPI and OpenMP    |
| `server_bare.py`           | Chat server with the same rules, filtering on a single thread        |
| `client.py`                | Terminal chat program for the `client` role                          |
| `receiver.py`              | Terminal chat program for the `receiver` role                        |
| `run.sh`                   | Opens `server.py`, `client.py`, `receiver.py` in three terminals     |
| `run_bare.sh`              | Opens `server_bare.py`, `client.py`, `receiver.py` in three terminals |
| `pyproject.toml`           | Project metadata. Depends on `mpi4py>=4.1.2`, `omp4py>=0.1`, Python `>=3.15` |
| `src/pnd_final_project/__init__.py` | uv package stub. `main()` only prints a greeting. Not used    |

## Wire format

Client, receiver and server exchange one JSON object per line over TCP (default
`127.0.0.1:5000`).

| Direction         | Object                                               | Meaning                                  |
| ----------------- | ---------------------------------------------------- | ---------------------------------------- |
| program -> server | `{"role": "client" \| "receiver", "name": str}`      | First line after connecting              |
| program -> server | `{"text": str}`                                      | A chat message                           |
| server -> program | `{"type": "chat", "name": str, "text": str}`         | A message from the other side            |
| server -> program | `{"type": "notice", "text": str}`                    | A server message to the sender           |

---

## `server.py`

Run: `mpirun -n R python server.py [--threads T] [--host H] [--port P] [--slowdown 0-100] [--base-time S]`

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

#### `log(text)`

Prints `HH:MM:SS text` and flushes.

#### `main()`

Parses arguments, builds a `TextProcessor` with `live=True`, then:
- ranks above 0 call `TextProcessor.worker_loop()` and return;
- rank 0 builds a `ChatServer` and runs `asyncio.run(chat.serve(host, port))`.

On Ctrl+C rank 0 shuts down the executor, calls `stop_workers()`, and prints
`Filter log: N blocked, N masked, N clean`.

| Argument      | Default     | Description                                                          |
| ------------- | ----------- | -------------------------------------------------------------------- |
| `--host`      | `127.0.0.1` | Address to listen on. `0.0.0.0` accepts other machines              |
| `--port`      | `5000`      | TCP port                                                             |
| `--threads`   | `2`         | OpenMP threads per MPI rank                                          |
| `--slowdown`  | `50`        | Delay per word in percent of `MAX_WORK_TIME`. Must be 0 to 100       |
| `--base-time` | none        | Seconds of a 1 x 1 run. Enables speedup and efficiency in the stats line |

`work_time` passed to the processor is `slowdown / 100 * MAX_WORK_TIME`.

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

#### `filter(text) -> (status, new_text, reason)`

Rank 0. Checks one message.

1. **Split:** `words = text.split()`; `n, r = divmod(len(words), size)`. Rank `i` gets
   `n + 1` words if `i < r`, otherwise `n`. Each job is `(words[start : start + count + 1], count)`,
   so every job includes the next word as a look-ahead.
2. **Scatter, check, gather:** `_start_round()`, `comm.scatter(jobs, root=0)`, rank 0 runs
   `check_chunk` on its own job, then `comm.gather(...)`. The elapsed time is stored in
   `last_time`.
3. **Combine:** walks the gathered results in rank order and word order, collecting the
   masked words, all banned words, and the distinct spam matches.
4. **Decide:**

| `status`    | Condition                | `new_text`            | `reason`                         |
| ----------- | ------------------------ | --------------------- | -------------------------------- |
| `"blocked"` | any spam match           | `None`                | `spam "<m1>", "<m2>"`            |
| `"masked"`  | no spam, banned word(s)  | masked words joined   | banned words, comma-separated    |
| `"clean"`   | nothing found            | masked words joined   | `""`                             |

With `live`, it also prints the steps `[1 split]`, `[2 scatter]`, `[3 check]`, `[4 gather]`,
a stats line (`R x T`, time, and speedup and efficiency when `base_time` is set), and
`[5 combine]`. Speedup is `base_time / time`, efficiency is `speedup / (size * threads)`.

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

#### `async handle(reader, writer)`

Handles one connection.
1. Reads the first line and takes `role`. If it is not valid JSON, lacks `role`, or the
   role is not in `PEER`, closes the connection.
2. Closes any older connection with the same role and registers the new one.
3. Sets `names[role]` from the `name` field (falls back to the existing name).
4. Sends and clears everything in `pending[role]`.
5. For each further line, takes `text` (stripped) and, if non-empty, awaits
   `process(role, text)`.
6. On disconnect or invalid JSON it stops, removes the writer if it is still the
   registered one, and closes the socket.

#### `async process(src, text)`

1. Runs `processor.filter(text)` on `mpi_thread` through `run_in_executor`.
2. Increments `counts[status]` and prints `[6 forward]` with the outcome and totals.
3. If `blocked`: sends the sender `{"type": "notice", "text": "message blocked: <reason>"}`
   and stops.
4. Otherwise sends `{"type": "chat", "name": <sender name>, "text": new_text}` to
   `PEER[src]`. If that side is not connected, the message is held and the sender gets
   a notice: `<dst> is not connected; delivering when it joins`.

#### `async serve(host, port)`

Starts `asyncio.start_server(self.handle, host, port)`, logs the rank and thread counts,
and serves until cancelled.

---

## `server_bare.py`

Run: `python server_bare.py [--host H] [--port P] [--slowdown 0-100]`

Same wire format, rules and TCP behavior as `server.py`, with no MPI and no OpenMP. It does
not import `mpi4py` or `omp4py`.

Identical to `server.py`: `PEER`, `MAX_WORK_TIME`, `BANNED_WORDS`, `SPAM_PATTERNS`,
`_WORD_RE`, `_SPAM_RE`, `check_word`, `log`, and the `ChatServer` methods `send`, `handle`
and `serve`.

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

Both files have the same code. They differ only in:

| Item               | `client.py`   | `receiver.py` |
| ------------------ | ------------- | ------------- |
| `ROLE`             | `"client"`    | `"receiver"`  |
| `--name` default   | `"Client"`    | `"Receiver"`  |
| Module docstring   | Client 1      | Receiver      |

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

#### `main()`

1. Parses `--name`, `--host` (default `127.0.0.1`), `--port` (default `5000`).
2. Connects with `socket.create_connection`. On failure exits with a message telling the
   user to start the server first.
3. Sends `{"role": ROLE, "name": name}`.
4. Starts `listen` on a daemon thread.
5. Loops on `input(PROMPT)`. Each non-empty stripped line is sent as `{"text": line}`.
6. Ctrl+C, EOF or a socket error ends the loop; the socket is closed.

The inner function `send(obj)` writes `json.dumps(obj) + "\n"` to the socket.

---

## `run.sh`

`./run.sh [RANKS] [THREADS] [SLOWDOWN] [BASE_TIME] [server args...]`

| Argument    | Default | Used as                                        |
| ----------- | ------- | ---------------------------------------------- |
| `RANKS`     | `1`     | `mpiexec -n RANKS`                             |
| `THREADS`   | `1`     | `--threads`                                    |
| `SLOWDOWN`  | `50`    | `--slowdown`                                   |
| `BASE_TIME` | none    | `--base-time`, if given                        |

Changes to the script's own directory, opens a terminal for the server (the
`$TERMINAL` command, default `xdg-terminal-exec`), waits 2 seconds, then opens terminals
for `client.py` and `receiver.py`. Programs are started with `uv run`. Each terminal waits
for Enter when its program exits.

## `run_bare.sh`

`./run_bare.sh [SLOWDOWN] [server args...]`

Same as `run.sh`, but starts `server_bare.py --slowdown SLOWDOWN` and has no ranks, threads
or base time.

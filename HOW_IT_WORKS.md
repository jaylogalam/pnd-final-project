# How it works (plain-language overview)

## Summary

This project is a small client-server chat system with a built-in moderator. Two programs
(`client.py` and `receiver.py`) chat through a central server (`server.py`) over TCP. The
server blocks spam and stars out bad words before delivering each message. To make the
checking faster, the server splits each message across several MPI workers, and each worker
splits its share across OpenMP threads. The speedup was measured by running the server
with different numbers of workers and threads on messages of different lengths.

## The idea

This is a small chat system with a built-in moderator. Two people chat, but they never
talk to each other directly. Every message goes through a **server** that checks it first:

- **Spam** (for example "free money") is blocked. The sender is told why.
- **Bad words** are covered with `****`.
- Clean messages pass through unchanged.

```
Client  ──▶  Server (moderator)  ──▶  Receiver
```

| Program       | What it is                                         |
| ------------- | -------------------------------------------------- |
| `client.py`   | One person's chat window. Type and read messages.  |
| `receiver.py` | The other person's chat window.                    |
| `server.py`   | The moderator in the middle. Checks every message. |

## System architecture

The system uses a **client-server** architecture. The server is the single central
component. Every other program is a client that connects to it, and clients never connect
to each other.

```mermaid
flowchart LR
    C["client.py<br/>(client)"] <-->|TCP :5000| S["server.py<br/>(server / moderator)"]
    R["receiver.py<br/>(client)"] <-->|TCP :5000| S
```

- **Clients** (`client.py`, `receiver.py`): start the connection, send what the user types,
  and show what comes back. They hold no moderation logic.
- **Server** (`server.py`): listens for connections, checks every message, and decides
  whether to deliver it, star out bad words, or block it as spam.
- **Why this fits:** the rules live in one place, so they apply the same way to every
  message, and clients stay simple.
- **Trade-off:** all traffic passes through the server, so if it goes down, nobody can chat.

## How the three programs talk to each other

The client and the receiver never connect to each other. Each one opens a single network
connection (TCP, port 5000 by default) to the server, like two people who each phone the
same switchboard. Everything is sent as short lines of text, one message per line.

```mermaid
sequenceDiagram
    participant C as client.py
    participant S as server.py
    participant R as receiver.py

    C->>S: connect: "I am the client, named Jaylo"
    R->>S: connect: "I am the receiver"
    C->>S: "what a damn day"
    Note over S: checks the message, covers "damn"
    S->>R: Jaylo: "what a **** day"
    R->>S: "free money now"
    Note over S: spam found
    S->>R: [server] message blocked: spam "free money"
    Note over C: receives nothing
```

If the other side is not connected yet, the server holds the message and delivers it when
that side joins, and tells the sender it is waiting.

## How a message is split up

Checking one short message is instant, so the server checks each word slowly on purpose
(the `--slowdown` setting) to make the teamwork visible. The diagram follows one message
of 8 words through a server with **2 workers** (MPI _ranks_) and **2 threads per worker**
(OpenMP _threads_):

```mermaid
flowchart TD
    M["Message arrives<br/>'claim your free money now it is damn'<br/>(8 words)"]
    S["Split into one piece per worker<br/>8 words / 2 workers = 4 words each"]
    M --> S

    S -->|hand out| W0["Worker 0 gets:<br/>claim your free money<br/>+ look-ahead word 'now'"]
    S -->|hand out| W1["Worker 1 gets:<br/>now it is damn"]

    W0 --> T00["Thread 0 checks<br/>claim: ok<br/>your: ok"]
    W0 --> T01["Thread 1 checks<br/>free: SPAM 'free money'<br/>money: ok"]
    W1 --> T10["Thread 0 checks<br/>now: ok<br/>it: ok"]
    W1 --> T11["Thread 1 checks<br/>is: ok<br/>damn: BANNED, now '****'"]

    T00 --> R0["Worker 0 results<br/>(its 2 threads' results)"]
    T01 --> R0
    T10 --> R1["Worker 1 results<br/>(its 2 threads' results)"]
    T11 --> R1

    R0 -->|gather| G
    R1 -->|gather| G

    G["Server collects the already-checked results<br/>and puts the words back in order"]
    G --> D{"Any spam found?"}
    D -- yes --> B["Message dropped,<br/>sender is told why"]
    D -- no --> F["Message sent on<br/>with bad words starred out"]
```

*Figure 1: one 8-word message moving through 2 workers × 2 threads.*

- **Split:** the words are shared out as evenly as possible, one piece per worker.
- **Look-ahead word:** each worker also gets the first word of the next piece, so a spam
  phrase that straddles two pieces ("free" | "money") is still caught.
- **Checking happens before the collecting:** every thread checks its own words (spam
  found, bad words starred out) on the workers. Only then are the finished results sent
  back to the server, which just puts them together and decides what to do with the message.
- **Threads:** inside a worker, the threads divide the worker's words between them and
  check them at the same time.

More workers and more threads means the message is checked faster.

## How the tests were performed

- **What was run:** the server was started many times with different settings, and the
  time it took to check one message was recorded for each run.
- **What was changed between runs:**
  - **Workers (R)** and **threads per worker (T)**, e.g. 1 x 1, 4 x 1, 2 x 2, 1 x 4, 4 x 4.
  - **Slowdown** (`--slowdown`), the artificial per-word delay.
  - **Message size:** the number of words and characters (18, 41 and 861 words).
  - **Baseline:** the server run with 1 worker and 1 thread (1 x 1), so nothing is
    split or run in parallel. It is the reference for every speedup.
- **How it was run:** every test was done by hand with the `run.sh` script. There was no
  automated benchmark for these numbers.
- **The script (`run.sh`):** it starts the whole system for one configuration:
  `./run.sh RANKS THREADS SLOWDOWN [BASE_TIME]`
  - `RANKS` is the number of workers (R). The server is started as `mpiexec -n RANKS`.
  - `THREADS` is the number of threads per worker (T), passed to the server as `--threads`.
  - `SLOWDOWN` is the artificial per-word delay in percent (0 to 100, default 50), passed
    as `--slowdown`. At 100 each word takes 0.1 s to check.
  - `BASE_TIME` is optional: the time of the 1 x 1 run, passed as `--base-time`.
  - It opens three terminals: the server first, then (after a 2 second wait for the
    server to start listening) `client.py` and `receiver.py`.
- **Steps for each test:**
  1. Run `./run.sh 1 1 SLOWDOWN`, send the test message from the client, and note the
     time the server prints. This is the baseline time.
  2. For every other configuration, run `./run.sh R T SLOWDOWN BASE_TIME` with the
     baseline time from step 1, and send the same message again.
  3. After checking each message, the server prints a line with `R x T`, `Time (s)`,
     `Speedup` and `Efficiency`. The time is how long the split, check and gather of that
     message took. Speedup and efficiency are only filled in when `BASE_TIME` was given.
  4. Copy these values into the tables by hand.
- **How the numbers are computed:** speedup = baseline time / run time. Efficiency =
  speedup / (R x T).

## Results and discussion

Timings for the same check run with different numbers of workers (R, MPI ranks) and
threads per worker (T, OpenMP threads). "No MPI" and 1 x 1 are the baseline: 1 worker, 1 thread.
Speedup is baseline time divided by run time. Efficiency is speedup divided by the total
number of workers × threads.

### 18 words, 73 characters

| R x T  | Time (s) | Speedup | Efficiency |
| ------ | -------- | ------- | ---------- |
| No MPI | 0.091    | -       | -          |
| 1 x 1  | 0.091    | 1.00    | 100%       |
| 4 x 1  | 0.029    | 3.13    | 78%        |
| 2 x 2  | 0.028    | 3.28    | 82%        |
| 1 x 4  | 0.026    | 3.45    | 86%        |
| 4 x 4  | 0.019    | 4.76    | 30%        |

- **Parallel runs help, but not fully.** With 4 units of parallelism the speedup is
  3.13x to 3.45x (78% to 86% efficiency), short of the ideal 4x.
- **4 x 4 is the weak spot.** It is the fastest run (0.019 s, 4.76x) but uses 16 units for
  18 words, so each thread checks only one or two words. Efficiency falls to 30% because
  the fixed work of splitting, gathering and starting threads is now a large part of the
  total time.
- **Threads are slightly ahead of workers.** 1 x 4 (0.026 s) beats 4 x 1 (0.029 s). This
  fits threads sharing memory and avoiding message passing between workers, but the gap
  is small and may be noise.

### 41 words, 164 characters

| R x T  | Time (s) | Speedup | Efficiency |
| ------ | -------- | ------- | ---------- |
| No MPI | 0.208    | -       | -          |
| 1 x 1  | 0.208    | 1.00    | 100%       |
| 4 x 1  | 0.058    | 3.57    | 89%        |
| 2 x 2  | 0.056    | 3.70    | 92%        |
| 1 x 4  | 0.057    | 3.66    | 91%        |
| 4 x 4  | 0.019    | 10.82   | 68%        |

- **Efficiency improves with more words.** The 4-unit runs now reach 89% to 92%,
  compared with 78% to 86% on 18 words, because each unit has more work to amortise the
  overhead.
- **Workers and threads are close.** 4 x 1, 2 x 2 and 1 x 4 differ by only 0.002 s, so no
  split is clearly better.
- **4 x 4 scales well but hits a floor.** It reaches 10.82x (68%), far better than on 18
  words. Its time of 0.019 s is identical to the 18-word 4 x 4 run, which suggests a
  fixed overhead of about that size. The tests do not measure this directly, so it is an
  interpretation.

### 861 words, 3,444 characters

| R x T  | Time (s) | Speedup | Efficiency |
| ------ | -------- | ------- | ---------- |
| No MPI | 4.364    | -       | -          |
| 1 x 1  | 4.360    | 1.00    | 100%       |
| 4 x 1  | 1.096    | 3.98    | 99%        |
| 2 x 2  | 1.097    | 3.97    | 99%        |
| 1 x 4  | 1.096    | 3.98    | 99%        |
| 4 x 4  | 0.281    | 15.51   | 97%        |

- **Near-ideal scaling.** Every 4-unit run reaches about 3.98x (99%) and 4 x 4 reaches
  15.51x (97%), taking the message from 4.364 s to 0.281 s. With about 54 words per
  thread, the splitting and gathering cost is tiny next to the checking.
- **Workers and threads are interchangeable.** 4 x 1, 2 x 2 and 1 x 4 take 1.096 to
  1.097 s, so at this size it does not matter whether the parallelism comes from workers
  or threads.

### Overall

- **Longer messages scale better.** At 4 x 4, efficiency rises from 30% (18 words) to
  68% (41 words) to 97% (861 words).
- **Parallelism pays off when there is enough work.** Short messages gain little from
  many workers, long messages gain almost the full amount.
- **Limits of these results.** Each configuration was run and recorded by hand, with few
  repetitions, so small differences are not reliable. Timings depend on the slowdown
  setting, which makes the per-word work artificial. The speedups show how the splitting
  scales, not how fast real moderation would be.

## Conclusion

Splitting the checking across MPI workers and OpenMP threads speeds it up. The server was
up to 15.51x faster than the 1 worker, 1 thread baseline (861 words, 4 workers x 4
threads, 97% efficiency), and every parallel configuration beat the baseline on every
message size. Workers and threads performed about the same at equal total parallelism, so
neither was clearly better in these tests.

The gain depends on the length of the text. Splitting is ideal only on larger texts:
near-full efficiency (97% to 99%) was reached only on the 861-word message. On short texts
it is not worth it. The message is still checked faster than the baseline, but efficiency
is low and drops as more workers and threads are added (30% at 4 x 4 for 18 words, 68% for
41 words). The fixed cost of splitting and gathering is a large part of the time, so extra
workers and threads are mostly wasted.

The MPI + OpenMP design is worth using when messages are long, where it
delivers close to the full speedup, and it adds little for short messages. These results
come from manual runs with few repetitions and an artificial per-word delay
(`--slowdown`), so they show how the splitting scales, not how fast real moderation would
be.

## How to use the system

You need two chat windows and the moderator running. One command opens all three for you.

1. **Start everything.** In the project folder, run `./run.sh`. Three terminal windows
   open: the server, the client and the receiver. Wait a couple of seconds.
2. **Chat.** Click the **client** window, type a message and press Enter. It appears in
   the **receiver** window. Reply from the receiver window the same way.
3. **See the moderator at work.**
   - Type `what a damn day`. The other side sees `what a **** day`.
   - Type `free money now`. It is not delivered, and you get a notice saying it was
     blocked as spam.
4. **Watch the server window.** It shows each message being checked and what was done
   with it. You do not need to touch it.
5. **Stop.** Press `Ctrl+C` in a window to close it. Closing the server prints a short
   summary of how many messages were blocked, masked and clean.

Good to know:
- If one side is not open yet, your message waits and is delivered when it joins.
- Optional settings: `./run.sh 4 2` uses 4 workers with 2 threads each, which checks long
  messages faster. `./run.sh 1 1 0` removes the artificial delay.

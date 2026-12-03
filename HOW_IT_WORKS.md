# How it works (plain-language overview)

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

## How the three programs talk to each other

The client and the receiver never connect to each other. Each one opens a single network
connection (TCP, port 5000 by default) to the server, like two people who each phone the
same switchboard. Everything is sent as short lines of text, one message per line.

1. **Introduce:** when a program connects, it tells the server who it is ("client" or
   "receiver") and its display name.
2. **Send:** whatever you type is sent to the server.
3. **Check:** the server checks it (see the next section).
4. **Deliver:** the server sends the checked message to the *other* program, or sends a
   notice back to the sender if the message was blocked.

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

- **Split:** the words are shared out as evenly as possible, one piece per worker.
- **Look-ahead word:** each worker also gets the first word of the next piece, so a spam
  phrase that straddles two pieces ("free" | "money") is still caught.
- **Checking happens before the collecting:** every thread checks its own words (spam
  found, bad words starred out) on the workers. Only then are the finished results sent
  back to the server, which just puts them together and decides what to do with the message.
- **Threads:** inside a worker, the threads divide the worker's words between them and
  check them at the same time.

More workers and more threads means the message is checked faster.

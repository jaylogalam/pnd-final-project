# Chat spam and profanity filter

Three programs, each run in its own terminal (or on its own machine), talking over TCP:

```
client.py  ──▶  server.py  ──▶  receiver.py
           ◀──  (N parallel ◀──
                 workers)
```

| File | Role |
|---|---|
| `client.py` | Client 1. Type chat messages; shows replies from the receiver |
| `server.py` | Every message goes through here. A pool of worker processes checks messages in parallel: spam is blocked (the sender is told why), bad words are replaced with `****`, then the message is forwarded to the other side. Logs every decision and prints totals on exit |
| `receiver.py` | Shows the filtered messages from the client and can reply; replies are filtered by the server too |

Client and receiver never talk directly; everything passes through the server.

## Running

Python 3.15, no extra packages. Start the server first, then the other two in separate terminals:

```
python server.py                 # 4 workers (default)
python receiver.py
python client.py
```

Type a message and press Enter. Ctrl+C quits any of them; the server then prints its filter log.

If the receiver isn't connected yet, the server holds the client's messages and delivers them
when it joins (and the other way round).

### Options

| Program | Option | Default | Meaning |
|---|---|---|---|
| server | `--workers N` | 4 | Parallel filter processes (try 1, 2, 3, 4) |
| server | `--work-time S` | 0.2 | Simulated seconds per check (randomized ±40%) |
| server | `--host H` | 127.0.0.1 | Use `0.0.0.0` to accept connections from other machines |
| all | `--port P` | 5000 | TCP port |
| client, receiver | `--host H` | 127.0.0.1 | Server address |
| client, receiver | `--name NAME` | Client / Receiver | Name the other side sees |

Real regex checks take microseconds; `--work-time` slows each check down so the parallel
workers are visible. Messages are checked in parallel but delivered in the order each side typed them.

## Filter rules

In `server.py`: `BANNED_WORDS` (masked) and `SPAM_PATTERNS` (blocked: links, `free money`,
`buy now`, suspicious domains).

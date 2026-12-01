"""Chat server. Every message from the client or the receiver comes here first, is
checked for spam and profanity by a pool of worker processes running in parallel,
and is then forwarded to the other side:

    client.py  <──>  server.py (N parallel workers)  <──>  receiver.py

Spam is blocked (the sender is told why); bad words are replaced with ****.

Run:  python server.py [--workers N] [--host H] [--port P] [--work-time S]
"""
import argparse
import asyncio
import json
import os
import random
import re
import time
from concurrent.futures import ProcessPoolExecutor

PEER = {"client": "receiver", "receiver": "client"}

# ---- Filter rules ---------------------------------------------------------------
BANNED_WORDS = ["damn", "crap", "idiot", "stupid", "trash", "loser", "noob", "hell"]
SPAM_PATTERNS = [
    r"https?://\S+",
    r"\bwww\.\S+",
    r"\b\S+\.(?:xyz|ru|top|click)\b",
    r"\bfree\s+(?:money|gift|nitro|followers)\b",
    r"\bbuy\s+now\b",
]
_WORD_RE = re.compile(r"\b(" + "|".join(map(re.escape, BANNED_WORDS)) + r")\b", re.I)
_SPAM_RE = re.compile("|".join(SPAM_PATTERNS), re.I)


def filter_message(text):
    """Return (status, new_text, reason). status: 'clean' | 'masked' | 'blocked'."""
    spam = _SPAM_RE.search(text)
    if spam:
        return "blocked", None, f'spam "{spam.group(0)}"'
    found = _WORD_RE.findall(text)
    if found:
        masked = _WORD_RE.sub(lambda m: "*" * len(m.group(0)), text)
        return "masked", masked, ", ".join(w.lower() for w in found)
    return "clean", text, ""


def check(text, work_time):
    """Runs in a worker process. Real regex checks take microseconds; work_time
    simulates a heavier check so the parallel workers are visible."""
    if work_time:
        time.sleep(work_time * random.uniform(0.6, 1.4))
    return (os.getpid(), *filter_message(text))


# ---- Server ---------------------------------------------------------------------
def log(text):
    print(time.strftime("%H:%M:%S"), text, flush=True)


class ChatServer:
    def __init__(self, pool, work_time):
        self.pool = pool
        self.work_time = work_time
        self.writers = {}                                   # role -> StreamWriter
        self.names = {"client": "Client", "receiver": "Receiver"}
        self.pending = {"client": [], "receiver": []}       # held until that side connects
        self.slots = {}                                     # worker pid -> worker number
        self.counts = {"blocked": 0, "masked": 0, "clean": 0}
        self.tasks = set()
        self.last = {"client": None, "receiver": None}      # newest message task per sender

    def send(self, role, obj):
        """Send to a connected side; otherwise hold it. Returns True if sent now."""
        writer = self.writers.get(role)
        if writer is None:
            self.pending[role].append(obj)
            return False
        writer.write((json.dumps(obj) + "\n").encode())
        return True

    async def handle(self, reader, writer):
        try:
            hello = json.loads(await reader.readline())
            role = hello["role"]
            if role not in PEER:
                raise ValueError(role)
        except (ValueError, KeyError, TypeError):
            writer.close()
            return
        old = self.writers.get(role)
        if old is not None:
            old.close()
        self.writers[role] = writer
        self.names[role] = hello.get("name") or self.names[role]
        log(f"{role} connected as {self.names[role]!r}")
        for obj in self.pending[role]:
            self.send(role, obj)
        self.pending[role].clear()
        try:
            async for raw in reader:
                text = json.loads(raw).get("text", "").strip()
                if text:
                    task = asyncio.create_task(self.process(role, text, self.last[role]))
                    self.last[role] = task
                    self.tasks.add(task)
                    task.add_done_callback(self.tasks.discard)
        except (ConnectionError, json.JSONDecodeError):
            pass
        finally:
            if self.writers.get(role) is writer:
                del self.writers[role]
                log(f"{role} disconnected")
            writer.close()

    async def process(self, src, text, prev):
        """The check runs in parallel with other messages, but results are delivered
        in the order the sender typed them: wait for the sender's previous message."""
        check_done = asyncio.get_running_loop().run_in_executor(
            self.pool, check, text, self.work_time)
        if prev is not None:
            await asyncio.wait([prev])
        pid, status, new_text, reason = await check_done
        slot = self.slots.setdefault(pid, len(self.slots) + 1)
        self.counts[status] += 1
        dst, name = PEER[src], self.names[src]
        shown = f'"{new_text}"' if new_text is not None else f'"{text}"'
        log(f"W{slot} (pid {pid})  {src} -> {dst}  {status.upper():<7}  {name}: {shown}"
            + (f"  ({reason})" if reason else ""))
        if status == "blocked":
            self.send(src, {"type": "notice", "text": f"message blocked: {reason}"})
            return
        if status == "masked":
            self.send(src, {"type": "notice", "text": f"bad words masked, sent as: {new_text}"})
        if not self.send(dst, {"type": "chat", "name": name, "text": new_text}):
            self.send(src, {"type": "notice",
                            "text": f"{dst} is not connected; delivering when it joins"})

    async def serve(self, host, port):
        server = await asyncio.start_server(self.handle, host, port)
        log(f"listening on {host}:{port} with {self.pool._max_workers} parallel workers"
            "  (Ctrl+C to stop)")
        async with server:
            await server.serve_forever()


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--host", default="127.0.0.1", help="use 0.0.0.0 to accept other machines")
    p.add_argument("--port", type=int, default=5000)
    p.add_argument("--workers", type=int, default=4, help="parallel filter processes")
    p.add_argument("--work-time", type=float, default=0.2,
                   help="simulated seconds per check (randomized ±40%%)")
    args = p.parse_args()

    with ProcessPoolExecutor(args.workers) as pool:
        chat = ChatServer(pool, args.work_time)
        try:
            asyncio.run(chat.serve(args.host, args.port))
        except KeyboardInterrupt:
            pass
        c = chat.counts
        print(f"\nFilter log: {c['blocked']} blocked, {c['masked']} masked, {c['clean']} clean")
        pool.shutdown(cancel_futures=True)


if __name__ == "__main__":
    main()

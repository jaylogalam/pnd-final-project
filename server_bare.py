"""Chat server, plain version: no MPI, no OpenMP. Every message from the client or
the receiver comes here first, is checked for spam and profanity, and is then
forwarded to the other side:

    client.py  <──>  server_bare.py  <──>  receiver.py

Spam is blocked (the sender is told why); bad words are replaced with ****.
The words of each message are checked one after another on a single thread.

Run:  python server_bare.py [--host H] [--port P] [--slowdown 0-100]
"""

import argparse
import asyncio
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor

PEER = {"client": "receiver", "receiver": "client"}
MAX_WORK_TIME = 0.1  # seconds per word at --slowdown 100

# ---- Filter rules ---------------------------------------------------------------
BANNED_WORDS = [
    "damn",
    "crap",
    "idiot",
    "stupid",
    "trash",
    "loser",
    "noob",
    "hell",
    "fuck",
    "shit",
]
SPAM_PATTERNS = [  # each spans at most two words
    r"https?://\S+",
    r"\bwww\.\S+",
    r"\b\S+\.(?:xyz|ru|top|click)\b",
    r"\bfree\s+(?:money|gift|nitro|followers)\b",
    r"\bbuy\s+now\b",
]
_WORD_RE = re.compile(r"\b(" + "|".join(map(re.escape, BANNED_WORDS)) + r")\b", re.I)
_SPAM_RE = re.compile("|".join(SPAM_PATTERNS), re.I)


def check_word(words, i, work_time):
    """Check words[i]. The next word is included so two-word spam ("free money")
    is found. Returns (masked_word, banned_words_found, spam_match_or_None)."""
    if work_time:
        # real checks take microseconds; makes the cost visible
        time.sleep(work_time)
    word = words[i]
    pair = word if i + 1 == len(words) else word + " " + words[i + 1]
    spam = _SPAM_RE.search(pair)
    found = [w.lower() for w in _WORD_RE.findall(word)]
    masked = _WORD_RE.sub(lambda m: "*" * len(m.group(0)), word)
    return masked, found, spam.group(0) if spam else None


def describe(checked):
    """One-phrase outcome of a check_word result."""
    masked, found, spam = checked
    if spam:
        return f'SPAM "{spam}"'
    if found:
        return f"BANNED {', '.join(found)} -> {masked}"
    return "ok"


def combine(masked, banned, spam):
    """Merge the per-word results into (status, new_text, reason)."""
    if spam:
        return "blocked", None, "spam " + ", ".join(f'"{s}"' for s in spam)
    if banned:
        return "masked", " ".join(masked), ", ".join(banned)
    return "clean", " ".join(masked), ""


def filter_text(text, work_time):
    """Check every word in order. Returns (status, new_text, reason, trace);
    trace is the list of log lines describing each step."""
    words = text.split()
    trace = [f"[1 split]    {len(words)} word{'s' * (len(words) != 1)}"]

    t0 = time.perf_counter()
    width = max((len(w) for w in words), default=4)
    trace.append("[2 check]    words are checked one at a time")
    trace.append(f"               {'word':<{width}}  time (from start)  result")
    masked, banned, spam = [], [], []
    for i, word in enumerate(words):
        start = time.perf_counter() - t0
        checked = check_word(words, i, work_time)
        end = time.perf_counter() - t0
        new_word, found, spam_hit = checked
        masked.append(new_word)
        banned += found
        if spam_hit and spam_hit not in spam:
            spam.append(spam_hit)
        trace.append(
            f"               {word:<{width}}  {start:5.3f}s - {end:5.3f}s  {describe(checked)}"
        )
    total = time.perf_counter() - t0
    trace.append("[  stats]   R x T   Time (s)   Speedup   Efficiency")
    trace.append(f"             1 x 1   {total:8.4f}   {1:7.2f}   {1:10.0%}   (this is the 1 x 1 base time)")

    status, new_text, reason = combine(masked, banned, spam)
    trace.append(
        f"[3 combine]  {status.upper()}"
        + (f" ({reason})" if reason else "")
        + (f': "{new_text}"' if new_text is not None else ": message dropped")
    )
    return status, new_text, reason, trace


# ---- TCP side -------------------------------------------------------------------
def log(text):
    print(time.strftime("%H:%M:%S"), text, flush=True)


class ChatServer:
    def __init__(self, work_time):
        self.work_time = work_time
        # filtering runs off the event loop, one message at a time in arrival order,
        # so the loop keeps serving connections while a message is being checked
        self.worker = ThreadPoolExecutor(1)
        self.writers = {}  # role -> StreamWriter
        self.names = {"client": "Client", "receiver": "Receiver"}
        self.pending = {"client": [], "receiver": []}  # held until that side connects
        self.counts = {"blocked": 0, "masked": 0, "clean": 0}

    def send(self, role, obj):
        """Send to a connected side; otherwise hold it. Returns True if sent now."""
        writer = self.writers.get(role)
        if writer is None:
            self.pending[role].append(obj)
            return False
        writer.write((json.dumps(obj) + "\n").encode())
        return True

    def attach(self, role, writer, hello):
        """Make `writer` the connection for `role`, replacing any older one."""
        old = self.writers.get(role)
        if old is not None:
            old.close()
        self.writers[role] = writer
        self.names[role] = hello.get("name") or self.names[role]
        log(f"{role} connected as {self.names[role]!r}")

    def flush_pending(self, role):
        """Deliver what was held while `role` was away."""
        for obj in self.pending[role]:
            self.send(role, obj)
        self.pending[role].clear()

    def detach(self, role, writer):
        if self.writers.get(role) is writer:
            del self.writers[role]
            log(f"{role} disconnected")
        writer.close()

    async def read_hello(self, reader):
        """First line of a connection. Returns the hello dict, or None if invalid."""
        try:
            hello = json.loads(await reader.readline())
            return hello if hello["role"] in PEER else None
        except ValueError, KeyError, TypeError:
            return None

    async def handle(self, reader, writer):
        hello = await self.read_hello(reader)
        if hello is None:
            writer.close()
            return
        role = hello["role"]
        self.attach(role, writer, hello)
        self.flush_pending(role)
        try:
            async for raw in reader:
                text = json.loads(raw).get("text", "").strip()
                if text:
                    await self.process(role, text)
        except ConnectionError, json.JSONDecodeError:
            pass
        finally:
            self.detach(role, writer)

    def totals(self):
        c = self.counts
        return f"{c['blocked']} blocked, {c['masked']} masked, {c['clean']} clean"

    def forward_outcome(self, status, src, dst):
        if status == "blocked":
            return f"not forwarded; {src} told it was blocked"
        if dst in self.writers:
            return f"forwarded to {dst}"
        return f"{dst} not connected; held until it joins"

    def deliver(self, src, dst, name, status, new_text, reason):
        """Send the filtered message on, or tell the sender why it was not."""
        if status == "blocked":
            self.send(src, {"type": "notice", "text": f"message blocked: {reason}"})
        elif not self.send(dst, {"type": "chat", "name": name, "text": new_text}):
            self.send(
                src,
                {"type": "notice", "text": f"{dst} is not connected; delivering when it joins"},
            )

    async def process(self, src, text):
        status, new_text, reason, trace = await asyncio.get_running_loop().run_in_executor(
            self.worker, filter_text, text, self.work_time
        )
        self.counts[status] += 1
        dst, name = PEER[src], self.names[src]
        trace.append(
            f"[4 forward]  {self.forward_outcome(status, src, dst)}"
            f"   | totals: {self.totals()}"
        )
        log(f'── {src} -> {dst}  {name}: "{text}"')
        print("\n".join("    " + line for line in trace) + "\n", flush=True)
        self.deliver(src, dst, name, status, new_text, reason)

    async def serve(self, host, port):
        server = await asyncio.start_server(self.handle, host, port)
        log(
            f"listening on {host}:{port}; messages are checked on a single thread"
            "  (Ctrl+C to stop)"
        )
        async with server:
            await server.serve_forever()


def parse_args():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument(
        "--host", default="127.0.0.1", help="use 0.0.0.0 to accept other machines"
    )
    p.add_argument("--port", type=int, default=5000)
    p.add_argument(
        "--slowdown",
        type=float,
        default=50,
        metavar="0-100",
        help="artificial delay per word, in percent: 0 = real speed, "
        f"100 = {MAX_WORK_TIME}s per word",
    )
    args = p.parse_args()
    if not 0 <= args.slowdown <= 100:
        p.error("--slowdown must be between 0 and 100")
    return args


def main():
    args = parse_args()
    chat = ChatServer(args.slowdown / 100 * MAX_WORK_TIME)
    try:
        asyncio.run(chat.serve(args.host, args.port))
    except KeyboardInterrupt:
        pass
    chat.worker.shutdown()
    print(f"\nFilter log: {chat.totals()}")


if __name__ == "__main__":
    main()

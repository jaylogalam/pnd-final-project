"""Chat server. Every message from the client or the receiver comes here first, is
checked for spam and profanity, and is then forwarded to the other side:

    client.py  <──>  server.py  <──>  receiver.py

Spam is blocked (the sender is told why); bad words are replaced with ****.

The text of each message is processed in parallel, on two levels:
  - MPI (mpi4py): rank 0 splits the message's words into one chunk per rank and
    scatters them; every rank checks its chunk; rank 0 gathers the results back.
  - OpenMP (omp4py): inside each rank, a `parallel for` spreads the chunk's words
    over T threads.
Rank 0 also runs the TCP side; the other ranks only process text.

Run:  mpirun -n R python server.py [--threads T] [--host H] [--port P] [--work-time S]
      python server.py              (a single rank)
"""

import os
import sys
import sysconfig

# mpi4py would re-enable the GIL, making the OpenMP threads run one at a time.
# Restart once with the GIL off (same process, so this is safe under mpirun).
if sysconfig.get_config_var("Py_GIL_DISABLED") and sys.flags.gil != 0:
    os.execv(sys.executable, [sys.executable, "-Xgil=0", *sys.argv])

import argparse
import asyncio
import json
import re
import signal
import time
from concurrent.futures import ThreadPoolExecutor

from mpi4py import MPI
from omp4py import omp, omp_get_thread_num

PEER = {"client": "receiver", "receiver": "client"}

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
        time.sleep(
            work_time
        )  # real checks take microseconds; makes the parallelism visible
    word = words[i]
    pair = word if i + 1 == len(words) else word + " " + words[i + 1]
    spam = _SPAM_RE.search(pair)
    found = [w.lower() for w in _WORD_RE.findall(word)]
    masked = _WORD_RE.sub(lambda m: "*" * len(m.group(0)), word)
    return masked, found, spam.group(0) if spam else None


@omp
def check_chunk(chunk, count, threads, work_time):
    """Runs on every rank. chunk = this rank's `count` words plus one look-ahead
    word. The words are checked by `threads` OpenMP threads in parallel."""
    results = [None] * count
    with omp("parallel for num_threads(threads) schedule(static)"):
        for i in range(count):
            results[i] = (*check_word(chunk, i, work_time), omp_get_thread_num())
    return results


class TextProcessor:
    """MPI side. Rank 0 calls filter(); ranks > 0 sit in worker_loop()."""

    def __init__(self, comm, threads, work_time):
        self.comm, self.threads, self.work_time = comm, threads, work_time
        self.size = comm.Get_size()

    def _start_round(self):
        # Wait for all ranks without spinning: idle ranks poll a non-blocking
        # barrier instead of burning a CPU core inside a blocking collective.
        req = self.comm.Ibarrier()
        while not req.Test():
            time.sleep(0.002)

    def worker_loop(self):
        signal.signal(signal.SIGINT, signal.SIG_IGN)  # rank 0 decides when to stop
        while True:
            self._start_round()
            job = self.comm.scatter(None, root=0)
            if job is None:
                return
            self.comm.gather(check_chunk(*job, self.threads, self.work_time), root=0)

    def stop_workers(self):
        self._start_round()
        self.comm.scatter([None] * self.size, root=0)

    def filter(self, text):
        """Rank 0: scatter the words, check them on all ranks, gather, combine.
        Returns (status, new_text, reason, placement); placement is one
        (word, rank, thread) per word."""
        words = text.split()
        n, r = divmod(len(words), self.size)
        jobs, start = [], 0
        for rank in range(self.size):
            count = n + (rank < r)
            jobs.append((words[start : start + count + 1], count))
            start += count
        self._start_round()
        mine = self.comm.scatter(jobs, root=0)
        results = self.comm.gather(
            check_chunk(*mine, self.threads, self.work_time), root=0
        )

        masked, banned, spam, placement = [], [], [], []
        for rank, chunk in enumerate(results):
            for word, (new_word, found, spam_hit, thread) in zip(jobs[rank][0], chunk):
                masked.append(new_word)
                banned += found
                if spam_hit and spam_hit not in spam:
                    spam.append(spam_hit)
                placement.append((word, rank, thread))
        if spam:
            return (
                "blocked",
                None,
                "spam " + ", ".join(f'"{s}"' for s in spam),
                placement,
            )
        if banned:
            return "masked", " ".join(masked), ", ".join(banned), placement
        return "clean", " ".join(masked), "", placement


# ---- TCP side (rank 0) ----------------------------------------------------------
def log(text):
    print(time.strftime("%H:%M:%S"), text, flush=True)


class ChatServer:
    def __init__(self, processor):
        self.processor = processor
        # one thread issues all MPI calls, so messages are processed one at a time,
        # in arrival order, while the event loop keeps serving connections
        self.mpi_thread = ThreadPoolExecutor(1)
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

    async def handle(self, reader, writer):
        try:
            hello = json.loads(await reader.readline())
            role = hello["role"]
            if role not in PEER:
                raise ValueError(role)
        except ValueError, KeyError, TypeError:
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
                    await self.process(role, text)
        except ConnectionError, json.JSONDecodeError:
            pass
        finally:
            if self.writers.get(role) is writer:
                del self.writers[role]
                log(f"{role} disconnected")
            writer.close()

    async def process(self, src, text):
        t0 = time.perf_counter()
        (
            status,
            new_text,
            reason,
            placement,
        ) = await asyncio.get_running_loop().run_in_executor(
            self.mpi_thread, self.processor.filter, text
        )
        elapsed = time.perf_counter() - t0
        self.counts[status] += 1
        c = self.counts
        dst, name = PEER[src], self.names[src]
        shown = new_text if new_text is not None else text
        log(
            f'{src} -> {dst}  {status.upper():<7}  {name}: "{shown}"'
            + (f"  ({reason})" if reason else "")
        )
        log(
            "    "
            + "  ".join(f"{w}@r{r}t{t}" for w, r, t in placement)
            + f"   [{len(placement)} words, {elapsed:.2f}s | totals: {c['blocked']} blocked,"
            f" {c['masked']} masked, {c['clean']} clean]"
        )
        if status == "blocked":
            self.send(src, {"type": "notice", "text": f"message blocked: {reason}"})
            return
        if not self.send(dst, {"type": "chat", "name": name, "text": new_text}):
            self.send(
                src,
                {
                    "type": "notice",
                    "text": f"{dst} is not connected; delivering when it joins",
                },
            )

    async def serve(self, host, port):
        server = await asyncio.start_server(self.handle, host, port)
        p = self.processor
        log(
            f"listening on {host}:{port}; each message is split over {p.size} MPI rank(s)"
            f" x {p.threads} OpenMP thread(s)  (Ctrl+C to stop)"
        )
        async with server:
            await server.serve_forever()


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument(
        "--host", default="127.0.0.1", help="use 0.0.0.0 to accept other machines"
    )
    p.add_argument("--port", type=int, default=5000)
    p.add_argument("--threads", type=int, default=2, help="OpenMP threads per MPI rank")
    p.add_argument(
        "--work-time",
        type=float,
        default=0.05,
        help="simulated seconds to check one word",
    )
    args = p.parse_args()

    processor = TextProcessor(MPI.COMM_WORLD, args.threads, args.work_time)
    if MPI.COMM_WORLD.Get_rank() != 0:
        processor.worker_loop()
        return

    chat = ChatServer(processor)
    try:
        asyncio.run(chat.serve(args.host, args.port))
    except KeyboardInterrupt:
        pass
    chat.mpi_thread.shutdown()
    processor.stop_workers()
    c = chat.counts
    print(
        f"\nFilter log: {c['blocked']} blocked, {c['masked']} masked, {c['clean']} clean"
    )


if __name__ == "__main__":
    main()

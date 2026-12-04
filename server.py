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

Run:  mpirun -n R python server.py [--threads T] [--host H] [--port P] [--slowdown 0-100] [--base-time S]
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
        # real checks take microseconds; makes the parallelism visible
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


def say(line):
    """Print one whole line at once so lines from different threads don't mix."""
    sys.stdout.write(line + "\n")
    sys.stdout.flush()


@omp
def check_chunk(chunk, count, threads, work_time, rank=0, live=False):
    """Runs on every rank. chunk = this rank's `count` words plus one look-ahead
    word. The words are checked by `threads` OpenMP threads in parallel.
    With `live`, each thread prints a line when it starts and when it finishes a
    word, so the work shows up while it happens.
    Returns (pid, seconds, per-word results); each result carries the thread
    number and its start/end time relative to this rank's start."""
    results = [None] * count
    t0 = time.perf_counter()
    with omp(
        "parallel for num_threads(threads) schedule(static) private(start, checked, thread)"
    ):
        for i in range(count):
            thread = omp_get_thread_num()
            start = time.perf_counter() - t0
            if live:
                say(f"               r{rank} t{thread}  {start:5.3f}s  checking {chunk[i]}")
            checked = check_word(chunk, i, work_time)
            results[i] = (*checked, thread, start, time.perf_counter() - t0)
            if live:
                say(
                    f"               r{rank} t{thread}  {results[i][5]:5.3f}s  "
                    f"{chunk[i]}: {describe(checked)}"
                )
    return os.getpid(), time.perf_counter() - t0, results


def split_jobs(words, size):
    """Give each rank its share of the words plus one look-ahead word.
    Returns one (chunk, count) per rank."""
    n, r = divmod(len(words), size)
    jobs, start = [], 0
    for rank in range(size):
        count = n + (rank < r)
        jobs.append((words[start : start + count + 1], count))
        start += count
    return jobs


def combine(results):
    """Merge the per-rank results into (status, new_text, reason)."""
    masked, banned, spam = [], [], []
    for _, _, chunk in results:
        for new_word, found, spam_hit, *_ in chunk:
            masked.append(new_word)
            banned += found
            if spam_hit and spam_hit not in spam:
                spam.append(spam_hit)
    if spam:
        return "blocked", None, "spam " + ", ".join(f'"{s}"' for s in spam)
    if banned:
        return "masked", " ".join(masked), ", ".join(banned)
    return "clean", " ".join(masked), ""


def say_combined(status, new_text, reason):
    say(
        f"    [5 combine]  {status.upper()}"
        + (f" ({reason})" if reason else "")
        + (f': "{new_text}"' if new_text is not None else ": message dropped")
    )


class TextProcessor:
    """MPI side. Rank 0 calls filter(); ranks > 0 sit in worker_loop()."""

    def __init__(self, comm, threads, work_time, base_time=None, live=False):
        self.comm, self.threads, self.work_time = comm, threads, work_time
        self.live = live  # print each step as it happens (server only)
        self.base_time = base_time  # seconds of a 1 x 1 run, for speedup/efficiency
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
            self.comm.gather(
                check_chunk(*job, self.threads, self.work_time, self.comm.Get_rank(), self.live),
                root=0,
            )

    def stop_workers(self):
        self._start_round()
        self.comm.scatter([None] * self.size, root=0)

    def _run_round(self, jobs):
        """Scatter the jobs, check on every rank, gather. Returns (results, seconds)."""
        t0 = time.perf_counter()
        self._start_round()
        mine = self.comm.scatter(jobs, root=0)
        results = self.comm.gather(
            check_chunk(*mine, self.threads, self.work_time, 0, self.live), root=0
        )
        return results, time.perf_counter() - t0

    def _say_scatter(self, words, jobs):
        say(
            f"    [1 split]    {len(words)} word{'s' * (len(words) != 1)} over {self.size} MPI rank(s): "
            + "   ".join(
                f"r{rank}: {' '.join(chunk[:count]) or '(none)'}"
                for rank, (chunk, count) in enumerate(jobs)
            )
        )
        ahead = [
            f'r{rank} +"{chunk[count]}"'
            for rank, (chunk, count) in enumerate(jobs)
            if count and len(chunk) > count
        ]
        say(
            "    [2 scatter]  comm.scatter sends each rank its words"
            + (f"; look-ahead word for two-word spam: {', '.join(ahead)}" if ahead else "")
        )
        say(
            f"    [3 check]    omp parallel for, {self.threads} thread(s) per rank, static schedule"
            " (times from each rank's start)"
        )

    def _say_gather(self, results, mpi_time):
        say(
            "    [4 gather]   comm.gather collects the results on rank 0: "
            + "   ".join(
                f"r{rank} (pid {pid}) {secs:.3f}s"
                for rank, (pid, secs, _) in enumerate(results)
            )
            + f"   | round trip {mpi_time:.3f}s"
        )

    def _say_stats(self, mpi_time):
        row = f"                 {self.size} x {self.threads:<3}  {mpi_time:8.3f}"
        if self.base_time and mpi_time:
            speedup = self.base_time / mpi_time
            row += (
                f"   {speedup:7.2f}   {speedup / (self.size * self.threads):10.0%}"
                f"   (base time {self.base_time:.3f}s)"
            )
        else:
            row += "   (no --base-time given)"
        say("    [  stats]   R x T   Time (s)   Speedup   Efficiency")
        say(row)

    def filter(self, text):
        """Rank 0: split the words, check them on all ranks, combine.
        Returns (status, new_text, reason). With `live`, every step is printed
        as it happens."""
        words = text.split()
        jobs = split_jobs(words, self.size)
        if self.live:
            self._say_scatter(words, jobs)
        results, mpi_time = self._run_round(jobs)
        self.last_time = mpi_time
        outcome = combine(results)
        if self.live:
            self._say_gather(results, mpi_time)
            self._say_stats(mpi_time)
            say_combined(*outcome)
        return outcome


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
        dst, name = PEER[src], self.names[src]
        log(f'── {src} -> {dst}  {name}: "{text}"')
        status, new_text, reason = await asyncio.get_running_loop().run_in_executor(
            self.mpi_thread, self.processor.filter, text
        )
        self.counts[status] += 1
        say(
            f"    [6 forward]  {self.forward_outcome(status, src, dst)}"
            f"   | totals: {self.totals()}\n"
        )
        self.deliver(src, dst, name, status, new_text, reason)

    async def serve(self, host, port):
        server = await asyncio.start_server(self.handle, host, port)
        p = self.processor
        log(
            f"listening on {host}:{port}; each message is split over {p.size} MPI rank(s)"
            f" x {p.threads} OpenMP thread(s)  (Ctrl+C to stop)"
        )
        async with server:
            await server.serve_forever()


def parse_args():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument(
        "--host", default="127.0.0.1", help="use 0.0.0.0 to accept other machines"
    )
    p.add_argument("--port", type=int, default=5000)
    p.add_argument("--threads", type=int, default=2, help="OpenMP threads per MPI rank")
    p.add_argument(
        "--slowdown",
        type=float,
        default=50,
        metavar="0-100",
        help="artificial delay per word, in percent: 0 = real speed, "
        f"100 = {MAX_WORK_TIME}s per word",
    )
    p.add_argument(
        "--base-time",
        type=float,
        metavar="S",
        help="seconds a 1 x 1 run took; enables speedup and efficiency in the stats line",
    )
    args = p.parse_args()
    if not 0 <= args.slowdown <= 100:
        p.error("--slowdown must be between 0 and 100")
    return args


def main():
    args = parse_args()
    processor = TextProcessor(
        MPI.COMM_WORLD,
        args.threads,
        args.slowdown / 100 * MAX_WORK_TIME,
        args.base_time,
        live=True,
    )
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
    print(f"\nFilter log: {chat.totals()}")


if __name__ == "__main__":
    main()

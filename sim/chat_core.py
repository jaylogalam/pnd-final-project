"""Shared settings and filtering logic.
No MPI import here, so the filter's worker processes stay MPI-free."""
import os
import pickle
import random
import re
import socket
import time

# ---- Settings (override with environment variables) ---------------------------
MESSAGES = int(os.environ.get("MESSAGES", 0))           # 0 = fire forever (Ctrl+C to stop)
FIRE_INTERVAL = float(os.environ.get("FIRE_INTERVAL", 0.08))  # seconds between fired messages
WORK_TIME = float(os.environ.get("WORK_TIME", 0.2))      # simulated seconds to check one message
WORKERS = int(os.environ.get("FILTER_WORKERS", 4))

SENDER, FILTER, RECEIVER = 0, 1, 2                        # MPI ranks
TAG_MSG, TAG_STOP = 1, 2

# ---- Dashboard events -----------------------------------------------------------
# The nodes report what they do to the dashboard (a separate, non-MPI program) over
# a unix datagram socket. Purely for display; the nodes never wait for it.
_sock = None


def emit(*event):
    global _sock
    path = os.environ.get("DASHBOARD_SOCK")
    if not path:
        return
    if _sock is None:
        _sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    try:
        _sock.sendto(pickle.dumps(event), path)
    except OSError:
        pass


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


# ---- Worker-process side -------------------------------------------------------
_events = None  # multiprocessing queue back to the filter's main process


def worker_init(events):
    global _events
    _events = events
    events.put(("hello", os.getpid()))


def check_message(msg):
    """Runs inside a worker process: announce start, 'work', then filter."""
    pid = os.getpid()
    _events.put(("start", pid, msg["id"]))
    # real regex checks take microseconds; this makes the parallel work visible
    time.sleep(WORK_TIME * random.uniform(0.6, 1.4))
    status, text, reason = filter_message(msg["text"])
    return msg, pid, status, text, reason


# ---- Fake chat generator ---------------------------------------------------------
_NORMAL = ["good game everyone", "anyone want to team up?", "gg wp", "nice shot!",
           "see you tomorrow", "who is streaming tonight", "lol that was close",
           "welcome to the chat", "can someone help me", "great stream today"]
_PROFANE = ["you are a stupid noob", "what the hell was that", "damn that lag",
            "total trash play", "idiot move, loser", "this crap game"]
_SPAM = ["FREE money at http://scam.xyz/win", "visit www.cheap-stuff.com now",
         "free nitro claim at promo.click", "buy now!!! best deals", "click https://bit.ly/abc123"]


def make_message(rng, msg_id):
    r = rng.random()
    pool = _NORMAL if r < 0.55 else _PROFANE if r < 0.8 else _SPAM
    return {"id": msg_id, "user": f"user{rng.randint(1, 50)}", "text": rng.choice(pool)}

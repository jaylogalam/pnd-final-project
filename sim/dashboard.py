"""Live 3-column Textual dashboard. Starts the three MPI nodes (Sender, Filter,
Receiver) itself and shows the events they report over a unix datagram socket.
It is display only; it is not part of the filtering system."""
import os
import pickle
import signal
import socket
import subprocess
import sys
import tempfile
import time
from collections import deque
from pathlib import Path

from rich.text import Text
from textual.app import App, ComposeResult
from textual.containers import Horizontal
from textual.widgets import Footer, Header, Input, Static
from chat_core import FIRE_INTERVAL, MESSAGES, WORK_TIME, WORKERS

HERE = Path(__file__).resolve().parent


VERDICT = {"blocked": ("BLOCKED", "bold red"), "masked": ("MASKED ", "bold magenta"),
           "clean": ("CLEAN  ", "bold green")}


def line(*parts):
    t = Text(no_wrap=True, overflow="ellipsis")
    for text, style in parts:
        t.append(text, style)
    return t


def lines_to_text(lines):
    out = Text(no_wrap=True, overflow="ellipsis")
    for i, ln in enumerate(lines):
        if i:
            out.append("\n")
        out.append_text(ln)
    return out


class Dashboard(App):
    TITLE = "Chat Spam & Profanity Filter (MPI)"
    BINDINGS = [("ctrl+q", "quit", "Quit"), ("ctrl+c", "quit", "Quit")]
    CSS = """
    #stats { height: auto; }
    #body { height: 1fr; }
    .col { width: 1fr; height: 1fr; border: round; padding: 0 1; text-wrap: nowrap; text-overflow: ellipsis; }
    #in { border: round dodgerblue; border-title-color: dodgerblue; }
    #mid { border: round yellow; border-title-color: yellow; }
    #out { border: round green; border-title-color: green; }
    """

    def __init__(self):
        super().__init__()
        self.inputs = {}      # id -> {"msg", "state", "worker"}
        self.slots = {}     # slot -> {"pid", "msg_id"}
        self.decisions = deque(maxlen=200)
        self.delivered = deque(maxlen=200)
        self.counts = {"fired": 0, "blocked": 0, "masked": 0, "clean": 0, "delivered": 0}
        self.filter_log = None
        self.finished = False
        self.t_start = time.perf_counter()
        self.t_end = None
        self.dirty = True
        self.proc = None
        self.error = None

    def compose(self) -> ComposeResult:
        yield Header()
        with Horizontal(id="body"):
            yield Static(id="in", classes="col")
            yield Static(id="mid", classes="col")
            yield Static(id="out", classes="col")
        yield Static(id="stats")
        yield Input(id="chat", placeholder="Type a chat message as You and press Enter")
        yield Footer()

    def on_mount(self):
        self.query_one("#in").border_title = "INPUT  Comp A: Sender"
        self.query_one("#mid").border_title = "PROCESSING  Comp B: Filter"
        self.query_one("#out").border_title = "OUTPUT  Comp C: Receiver"
        self.tmp = tempfile.TemporaryDirectory()
        path = os.path.join(self.tmp.name, "events.sock")
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 << 20)
        self.sock.bind(path)
        self.sock.setblocking(False)
        self.user_path = os.path.join(self.tmp.name, "you.sock")
        self.user_sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.errfile = open(os.path.join(self.tmp.name, "mpi.err"), "w+")
        py = sys.executable
        cmd = ["mpirun", "--oversubscribe",
               "-n", "1", py, "sender.py", ":", "-n", "1", py, "filter_server.py",
               ":", "-n", "1", py, "receiver.py"]
        # own session: the MPI job never touches our terminal and can be killed as a group
        self.proc = subprocess.Popen(
            cmd, cwd=HERE, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=self.errfile, start_new_session=True,
            env={**os.environ, "DASHBOARD_SOCK": path, "USER_SOCK": self.user_path, "PYTHON_GIL": "0"})
        self.set_interval(0.05, self.poll)
        self.query_one("#chat").focus()

    # ---- events from the nodes ------------------------------------------------
    def poll(self):
        while True:
            try:
                data = self.sock.recv(65536)
            except BlockingIOError:
                break
            self.handle(pickle.loads(data))
            self.dirty = True
        if self.proc.poll() not in (None, 0) and not self.finished and not self.error:
            self.errfile.seek(0)
            self.error = self.errfile.read().strip() or f"mpirun exited with code {self.proc.returncode}"
            self.dirty = True
        if self.dirty or not self.finished:
            self.dirty = False
            self.redraw()

    def handle(self, ev):
        kind = ev[0]
        if kind == "fired":
            msg = ev[1]
            self.counts["fired"] += 1
            self.inputs.setdefault(msg["id"], {"state": "sent", "worker": None})["msg"] = msg
            while len(self.inputs) > 300:  # endless run: keep memory and redraw cost bounded
                del self.inputs[next(iter(self.inputs))]
        elif kind == "workers":
            for pid, slot in ev[1]:
                self.slots[slot] = {"pid": pid, "msg_id": None}
        elif kind == "queued":
            entry = self.inputs.setdefault(ev[1], {"state": "sent", "worker": None})
            if entry["state"] == "sent":
                entry["state"] = "queued"
        elif kind == "start":
            _, slot, msg_id = ev
            self.slots[slot]["msg_id"] = msg_id
            self.inputs.setdefault(msg_id, {}).update(state="checking", worker=slot)
        elif kind == "done":
            _, slot, msg_id, verdict, text, reason = ev
            if self.slots[slot]["msg_id"] == msg_id:
                self.slots[slot]["msg_id"] = None
            self.inputs.setdefault(msg_id, {}).update(state=verdict, worker=slot)
            self.counts[verdict] += 1
            self.decisions.append((msg_id, slot, verdict, reason))
        elif kind == "delivered":
            self.counts["delivered"] += 1
            self.delivered.append(ev[1])
        elif kind == "filter_log":
            self.filter_log = ev[1]
        elif kind == "receiver_done":
            self.finished = True
            self.t_end = time.perf_counter()

    # ---- drawing ------------------------------------------------------------
    def rows(self, widget_id):
        return max(3, self.query_one(widget_id).size.height - 2)

    def redraw(self):
        self.query_one("#in").update(self.input_column(self.rows("#in")))
        self.query_one("#mid").update(self.processing_column(self.rows("#mid")))
        self.query_one("#out").update(self.output_column(self.rows("#out")))
        self.query_one("#stats").update(self.stats())

    def input_column(self, rows):
        lines = []
        for msg_id in sorted(self.inputs)[-rows:]:
            msg = self.inputs[msg_id].get("msg")
            if msg:
                lines.append(line((f"{msg['user']:>7}: {msg['text']}", "")))
        return lines_to_text(lines)

    def processing_column(self, rows):
        lines = [line(("Workers (separate processes, in parallel)", "bold"))]
        for slot in sorted(self.slots):
            w = self.slots[slot]
            head = [(f" Worker {slot} ", "bold yellow"), (f"pid {w['pid']}  ", "dim")]
            if w["msg_id"] is None:
                lines.append(line(*head, ("idle", "dim")))
            else:
                text = self.inputs.get(w["msg_id"], {}).get("msg", {}).get("text", "")
                lines.append(line(*head, (f"checking #{w['msg_id']} ", "yellow"), (f'"{text}"', "")))
        waiting = [i for i, e in sorted(self.inputs.items()) if e.get("state") in ("sent", "queued")]
        lines.append(line((" Waiting for a free worker: ", "dim"),
                          (" ".join(f"#{i}" for i in waiting) or "none", "")))
        lines.append(Text(""))
        lines.append(line(("Decisions (filter log)", "bold")))
        room = rows - len(lines)
        for msg_id, slot, verdict, reason in (list(self.decisions)[-room:] if room > 0 else []):
            label, style = VERDICT[verdict]
            lines.append(line((f" #{msg_id:<3} ", "bold"), (f"W{slot} ", "yellow"),
                              (label, style), (f"  {reason}", "dim")))
        return lines_to_text(lines)

    def output_column(self, rows):
        lines = []
        for m in list(self.delivered)[-rows:]:
            style = "magenta" if m["verdict"] == "masked" else "green"
            lines.append(line((f"{m['user']:>7}: ", ""), (m["text"], style)))
        return lines_to_text(lines)

    def stats(self):
        t = Text(justify="center")
        if self.error:
            t.append("MPI job failed: " + self.error[-300:].replace("\n", " "), "bold red")
        elif self.finished and self.filter_log:
            f = self.filter_log
            t.append(f"FINISHED. Filter log: {f['blocked']} spam blocked, {f['masked']} masked, "
                     f"{f['clean']} clean.  Press Ctrl+Q to exit.", "bold")
        return t

    def on_input_submitted(self, event):
        text = event.value.strip()
        event.input.value = ""
        if not text:
            return
        try:
            self.user_sock.sendto(text.encode(), self.user_path)
        except OSError:
            pass  # sender not up yet or already finished

    def stop_job(self):
        if self.proc and self.proc.poll() is None:
            os.killpg(self.proc.pid, signal.SIGTERM)
            try:
                self.proc.wait(5)
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)

    def action_quit(self):
        self.stop_job()
        self.exit()


if __name__ == "__main__":
    app = Dashboard()
    try:
        app.run()
    finally:
        app.stop_job()

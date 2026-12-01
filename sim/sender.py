"""Comp A (MPI rank 0): continuously fires chat messages at the filter.
Also forwards messages typed into the dashboard ("You") into the same queue."""
import os
import random
import select
import socket
import time
from mpi4py import MPI
from chat_core import FILTER, FIRE_INTERVAL, MESSAGES, TAG_MSG, TAG_STOP, emit, make_message

comm = MPI.COMM_WORLD
rng = random.Random(42)

user_sock = None
if os.environ.get("USER_SOCK"):
    user_sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    user_sock.bind(os.environ["USER_SOCK"])
    user_sock.setblocking(False)


def fire(msg):
    comm.send(msg, dest=FILTER, tag=TAG_MSG)
    emit("fired", msg)


next_id, auto_sent = 1, 0
next_fire = time.monotonic()
while MESSAGES == 0 or auto_sent < MESSAGES:
    wait = max(0.0, next_fire - time.monotonic())
    if user_sock and select.select([user_sock], [], [], wait)[0]:
        text = user_sock.recv(4096).decode(errors="replace").strip()
        if text:
            fire({"id": next_id, "user": "You", "text": text})
            next_id += 1
        continue
    if not user_sock:
        time.sleep(wait)
    if time.monotonic() >= next_fire:
        fire(make_message(rng, next_id))
        next_id += 1
        auto_sent += 1
        next_fire += FIRE_INTERVAL

comm.send(None, dest=FILTER, tag=TAG_STOP)

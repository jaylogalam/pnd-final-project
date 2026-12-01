"""Comp B (MPI rank 1): hands every incoming message to a free worker process
(checked in parallel), masks bad words, blocks spam, forwards clean messages
to the Receiver and keeps a log of what it blocked."""
import multiprocessing as mp
import queue
import time
from chat_core import (RECEIVER, SENDER, TAG_MSG, TAG_STOP, WORKERS, check_message, emit,
                       worker_init)


def main():
    from mpi4py import MPI  # imported here: spawned workers re-import this module and must not init MPI
    comm = MPI.COMM_WORLD
    status = MPI.Status()

    event = emit
    ctx = mp.get_context("spawn")
    worker_events = ctx.Queue()   # workers -> this process ("hello", "start")
    results = queue.Queue()       # finished checks (filled by the pool's callback thread)
    slot_of = {}                  # worker pid -> worker number 1..N
    counts = {"blocked": 0, "masked": 0, "clean": 0}

    with ctx.Pool(WORKERS, initializer=worker_init, initargs=(worker_events,)) as pool:
        while len(slot_of) < WORKERS:          # wait until every worker is up
            _, pid = worker_events.get()
            slot_of[pid] = len(slot_of) + 1
        event("workers", sorted(slot_of.items(), key=lambda kv: kv[1]))

        in_flight, sender_done = 0, False
        while not (sender_done and in_flight == 0):
            idle = True
            # 1. accept newly fired messages and queue them for the workers
            while comm.iprobe(source=SENDER, tag=MPI.ANY_TAG, status=status):
                idle = False
                msg = comm.recv(source=SENDER, tag=status.Get_tag())
                if status.Get_tag() == TAG_STOP:
                    sender_done = True
                    break
                in_flight += 1
                pool.apply_async(check_message, (msg,), callback=results.put,
                                 error_callback=results.put)
                event("queued", msg["id"])
            # 2. report which worker started on which message
            while True:
                try:
                    kind, pid, msg_id = worker_events.get_nowait()
                except queue.Empty:
                    break
                idle = False
                event("start", slot_of[pid], msg_id)
            # 3. finished checks: log, forward clean ones to the Receiver
            while True:
                try:
                    res = results.get_nowait()
                except queue.Empty:
                    break
                if isinstance(res, BaseException):
                    raise res
                idle = False
                in_flight -= 1
                msg, pid, verdict, text, reason = res
                counts[verdict] += 1
                event("done", slot_of[pid], msg["id"], verdict, text, reason)
                if verdict != "blocked":
                    comm.send({**msg, "text": text, "verdict": verdict}, dest=RECEIVER, tag=TAG_MSG)
            if idle:
                time.sleep(0.01)

    comm.send(None, dest=RECEIVER, tag=TAG_STOP)
    event("filter_log", counts)


if __name__ == "__main__":
    main()

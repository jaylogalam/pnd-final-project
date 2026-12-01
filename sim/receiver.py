"""Comp C (MPI rank 2): receives only the clean (already masked) messages."""
from mpi4py import MPI
from chat_core import FILTER, TAG_STOP, emit

comm = MPI.COMM_WORLD
status = MPI.Status()
total = 0
while True:
    msg = comm.recv(source=FILTER, tag=MPI.ANY_TAG, status=status)
    if status.Get_tag() == TAG_STOP:
        break
    total += 1
    emit("delivered", msg)
emit("receiver_done", total)

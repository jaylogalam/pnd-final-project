"""Benchmark the server's text filter for several ranks x threads (R x T) settings.

Run:  python bench.py [--words N] [--reps K] [--slowdown 0-100] [--configs 1x1,4x1,...]

Prints Time, Speedup (vs. the first config) and Efficiency (speedup / (R*T)).
Each config runs `mpirun -n R python bench.py --worker ...` as a fresh job.
"""
import argparse
import subprocess
import sys
import time

DEFAULT_CONFIGS = "1x1,4x1,2x2,1x4,4x4"


def message(words):
    base = "hello there this is a perfectly normal chat message with some damn words".split()
    return " ".join(base[i % len(base)] for i in range(words))


def worker(args):
    """Runs under mpirun. Rank 0 times the filter; other ranks serve it."""
    from mpi4py import MPI
    from server import MAX_WORK_TIME, TextProcessor

    proc = TextProcessor(MPI.COMM_WORLD, args.threads, args.slowdown / 100 * MAX_WORK_TIME)
    if MPI.COMM_WORLD.Get_rank() != 0:
        proc.worker_loop()
        return
    text = message(args.words)
    proc.filter(text)  # warm-up
    total = 0.0
    for _ in range(args.reps):
        proc.filter(text)
        total += proc.last_time  # parallel round only, not the serial baseline run
    elapsed = total / args.reps
    proc.stop_workers()
    print(f"RESULT {elapsed}")


def run_config(r, t, args):
    mpirun = ["mpirun"]
    version = subprocess.run(["mpirun", "--version"], capture_output=True, text=True).stdout
    if "Open MPI" in version:
        mpirun.append("--oversubscribe")  # allow more ranks than cores
    cmd = [*mpirun, "-n", str(r), sys.executable, __file__, "--worker",
           "--threads", str(t), "--words", str(args.words), "--reps", str(args.reps),
           "--slowdown", str(args.slowdown)]
    out = subprocess.run(cmd, capture_output=True, text=True)
    for line in out.stdout.splitlines():
        if line.startswith("RESULT "):
            return float(line.split()[1])
    sys.exit(f"{r}x{t} failed:\n{out.stdout}{out.stderr}")


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--threads", type=int, default=1, help=argparse.SUPPRESS)
    p.add_argument("--words", type=int, default=64, help="words per message")
    p.add_argument("--reps", type=int, default=3, help="timed repetitions per config")
    p.add_argument("--configs", default=DEFAULT_CONFIGS, help="comma list of RxT")
    p.add_argument("--slowdown", type=float, default=50, help="0 = real speed, 100 = max delay per word")
    args = p.parse_args()
    if args.worker:
        return worker(args)

    print(f"{'Stage':<24}{'R x T':<8}{'Time (s)':>10}{'Speedup':>10}{'Efficiency':>12}")
    base = None
    for cfg in args.configs.split(","):
        r, t = map(int, cfg.lower().split("x"))
        secs = run_config(r, t, args)
        base = base or secs
        speedup = base / secs
        print(f"{'Filter (server.py)':<24}{f'{r} x {t}':<8}{secs:>10.3f}"
              f"{speedup:>10.2f}{speedup / (r * t):>12.0%}", flush=True)


if __name__ == "__main__":
    main()

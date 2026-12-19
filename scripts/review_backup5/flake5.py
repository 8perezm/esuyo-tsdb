#!/usr/bin/env python3
"""Repeat stalled_stream_statement_timeout_frees_blocking_thread alone and
under 8 CPU burners for the branch and the pre-fix binary.

Usage: flake5.py <branch-test-exe> <old-test-exe> [alone_n] [burn_n]
The test executables are the built `select_stream-<hash>` binaries.
"""
import glob
import multiprocessing
import os
import subprocess
import sys
import time

TEST = "stalled_stream_statement_timeout_frees_blocking_thread"


def burn(stop):
    x = 0
    while not stop.is_set():
        x = (x * 6364136223846793005 + 1442695040888963407) & ((1 << 64) - 1)


def run(exe, n, burners):
    m = multiprocessing.Manager()
    stop = m.Event()
    procs = []
    if burners:
        for _ in range(8):
            p = multiprocessing.Process(target=burn, args=(stop,), daemon=True)
            p.start(); procs.append(p)
    ok = 0
    failed = 0
    errs = []
    t0 = time.time()
    try:
        for i in range(n):
            try:
                p = subprocess.run([exe, TEST, "--exact", "--test-threads=1", "--nocapture"],
                                   capture_output=True, text=True, timeout=40)
                if p.returncode == 0:
                    ok += 1
                else:
                    failed += 1
                    if len(errs) < 3:
                        errs.append(f"i={i} rc={p.returncode}: "
                                    + (p.stdout + p.stderr)[-300:].replace("\n", " "))
            except subprocess.TimeoutExpired:
                failed += 1
                if len(errs) < 3:
                    errs.append(f"i={i} TIMEOUT")
    finally:
        stop.set()
        for p in procs:
            p.join(timeout=5)
            if p.is_alive():
                p.terminate(); p.join(timeout=5)
    print(f"FLAKE {os.path.basename(exe)} burners={burners} n={n} ok={ok} fail={failed} "
          f"secs={time.time()-t0:.1f} errs={errs}", flush=True)
    return failed


def main():
    branch, old = sys.argv[1], sys.argv[2]
    alone = int(sys.argv[3]) if len(sys.argv) > 3 else 100
    burn = int(sys.argv[4]) if len(sys.argv) > 4 else 50
    total = 0
    for exe in (branch, old):
        total += run(exe, alone, 0)
        total += run(exe, burn, 8)
    print(f"FLAKE5-DONE total_fail={total}", flush=True)


if __name__ == "__main__":
    main()

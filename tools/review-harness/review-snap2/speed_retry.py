#!/usr/bin/env python3
"""Fill missing review-snap2 speed runs, waiting for load1 < 2."""
import json
import os
import subprocess
import sys
import time

L = os.path.expanduser("~/bench/wt-review-snap2-lap")
OUT = os.path.join(L, "speed.jsonl")
B = os.path.join(L, "esuyo-branch-d3")
M = os.path.join(L, "esuyo-pristine-d3")
SEQ = ["branch", "main", "branch", "main", "branch", "main", "branch", "main", "main"]
LOG = os.path.join(L, "speed-retry.log")


def done():
    have = set()
    if os.path.exists(OUT):
        for line in open(OUT):
            try:
                d = json.loads(line)
            except Exception:
                continue
            if "workload" in d:
                have.add(d["run"])
    return have


def load1():
    return float(os.getloadavg()[0])


def main():
    deadline = time.time() + 3600
    while time.time() < deadline:
        have = done()
        missing = [i for i in range(len(SEQ)) if i not in have]
        if not missing:
            print(f"ALL_SPEED_RUNS_DONE have={sorted(have)}", flush=True)
            return 0
        i = missing[0]
        ld = load1()
        if ld > 1.9:
            print(f"WAIT_LOAD current={ld:.2f} need<2 next_run={i}", flush=True)
            time.sleep(20)
            continue
        cmd = ["bash", "-lc", f"cd {L} && ~/bench/run/quiet python3 speed_review.py "
               f"--branch-bin {B} --main-bin {M} --out {OUT} "
               f"--seq {SEQ[i]} --start {i}"]
        print(f"RUN {i} {SEQ[i]} load1={ld:.2f}", flush=True)
        with open(LOG, "a") as fh:
            p = subprocess.run(cmd, stdout=fh, stderr=subprocess.STDOUT, timeout=700)
        print(f"RUN {i} RC={p.returncode}", flush=True)
    print("SPEED_RETRY_DEADLINE", flush=True)
    return 1


if __name__ == "__main__":
    sys.exit(main())

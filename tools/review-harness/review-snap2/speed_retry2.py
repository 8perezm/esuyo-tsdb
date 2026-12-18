#!/usr/bin/env python3
"""Fill remaining review-snap2 speed runs 7,8 (main, main-control).

Waits for load1 < 2, tolerates long shared slot-lock waits, catches per-run
timeouts so one stuck run cannot kill the driver. Hard overall deadline.
"""
import json
import os
import subprocess
import sys
import time

L = os.path.expanduser("~/bench/wt-review-snap2-lap")
OUT = os.path.join(L, "speed.jsonl")
B = os.path.join(L, "esuyo-branch-d3")
M = os.path.join(L, "esuyo-pristine-d3")
SEQ = {7: "main", 8: "main"}  # run 8 is the main/main control vs run 7
LOG = os.path.join(L, "speed-retry2.log")
DEADLINE = time.time() + 1200  # 20 min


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
    while time.time() < DEADLINE:
        have = done()
        missing = [i for i in SEQ if i not in have]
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
        try:
            with open(LOG, "a") as fh:
                p = subprocess.run(cmd, stdout=fh, stderr=subprocess.STDOUT,
                                   timeout=1000)
            print(f"RUN {i} RC={p.returncode}", flush=True)
        except subprocess.TimeoutExpired:
            print(f"RUN {i} TIMEOUT (data may still be present)", flush=True)
        except Exception as e:
            print(f"RUN {i} EXC {e}", flush=True)
        time.sleep(5)
    print("SPEED_RETRY2_DEADLINE", flush=True)
    return 1


if __name__ == "__main__":
    sys.exit(main())

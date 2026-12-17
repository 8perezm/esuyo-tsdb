#!/usr/bin/env python3
"""Run scripts/review_backup6/nasty_loop.py N times and tally apply-poison.

Usage:
  poison_driver.py <bin-label> <nasty-rounds> <count> <port0>

Reads ESUYO_BIN from the environment; fixes RB_ROOT to /dev/shm/rb6-<label>-<rounds>.
Each iteration is a fresh server on a loopback port in [port0+1, port0+49].
Keeps the work dir of a poisoned run (for log inspection), deletes clean ones.
Prints one RESULT line per run plus a SUMMARY line.
"""
import os
import re
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.abspath(os.path.join(HERE, "..", "..", "..", ".."))
# nasty_loop.py lives in scripts/review_backup6 of the copied src tree.
NASTY = os.environ.get(
    "RB_NASTY",
    os.path.join(os.environ.get("HOME", "/home/agent"),
                 "bench/wt-review-backup6/src/scripts/review_backup6/nasty_loop.py"),
)

LABEL = sys.argv[1]
ROUNDS = int(sys.argv[2])
COUNT = int(sys.argv[3])
PORT0 = int(sys.argv[4])
ROOT = os.environ.get("RB_ROOT", f"/dev/shm/rb6-{LABEL}-{ROUNDS}")
os.makedirs(ROOT, exist_ok=True)

env = dict(os.environ)
env["PYTHONPATH"] = os.environ.get("PYTHONPATH", os.path.join(
    os.environ.get("HOME", "/home/agent"), "bench/pyclient"))
env["ESUYO_BIN"] = env["ESUYO_BIN"]
env["RB_PORT0"] = str(PORT0)
env["RB_ROOT"] = ROOT
env["NASTY_ROUNDS"] = str(ROUNDS)

poisoned = 0
failed = 0
clean = 0
for i in range(COUNT):
    run = f"{LABEL}-{i}"
    try:
        p = subprocess.run([sys.executable, NASTY, run], env=env,
                           capture_output=True, text=True, timeout=210)
        out = (p.stdout or "").strip().splitlines()
        line = [ln for ln in out if ln.startswith("RESULT ")]
        line = line[-1] if line else (out[-1] if out else "")
        poison = "poisoned=True" in line
        if poison:
            poisoned += 1
        elif "PASS" in line:
            clean += 1
        else:
            failed += 1
        print(f"RUN {run} rc={p.returncode} {line[:900]}", flush=True)
        if p.stderr:
            err = p.stderr.strip().splitlines()
            if err:
                print(f"RUN {run} stderr: {err[-1][:300]}", flush=True)
    except subprocess.TimeoutExpired:
        failed += 1
        print(f"RUN {run} TIMEOUT", flush=True)
    finally:
        # Delete clean run dirs; keep poisoned/failed dirs for log inspection.
        base = os.path.join(ROOT, f"run-{run}")
        # A run dir is kept only if its server.log mentions apply state poisoned.
        keep = False
        logp = os.path.join(base, "server.log")
        if os.path.isfile(logp):
            try:
                with open(logp, "r", errors="replace") as f:
                    keep = "apply state poisoned" in f.read()
            except Exception:
                keep = False
        if not keep:
            shutil.rmtree(base, ignore_errors=True)

print(f"SUMMARY label={LABEL} rounds={ROUNDS} count={COUNT} "
      f"poisoned={poisoned} clean={clean} other_fail={failed}", flush=True)

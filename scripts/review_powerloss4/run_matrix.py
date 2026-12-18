#!/usr/bin/env python3
"""review_powerloss4 seed/variant matrix driver.

Runs the self-contained copy of raft_powerloss.py (same directory, so the
patched common.py port allocator 22300-22349 is used) for a list of seeds,
each with `--cuts` cuts, and prints a compact pass/fail summary.

All run/data directories live on the caller-provided --work root (put this
on /dev/shm on the bench laptop). Every server is started with a timeout by
the harness itself; this driver adds an overall per-seed timeout.

Usage:
  ESUYO_BIN=... PYTHONPATH=$HOME/bench/pyclient \
  python3 run_matrix.py --shim ./shim.so --work /dev/shm/rpl4-runs \
      --seeds 1,2,3,4,5,1234 --cuts 30 --timeout 900
"""
import argparse, os, pathlib, subprocess, sys, time

HERE = pathlib.Path(__file__).resolve().parent
HARNESS = HERE / "raft_powerloss.py"

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--shim", default=str(HERE / "shim.so"))
    ap.add_argument("--work", required=True)
    ap.add_argument("--seeds", default="1,2,3,4,5,1234")
    ap.add_argument("--cuts", type=int, default=30)
    ap.add_argument("--timeout", type=int, default=900, help="per-seed wall clock seconds")
    a = ap.parse_args()
    work = pathlib.Path(a.work).resolve()
    work.mkdir(parents=True, exist_ok=True)
    seeds = [int(s) for s in a.seeds.split(",") if s.strip()]
    results = []
    for seed in seeds:
        wd = work / f"seed{seed}"
        wd.mkdir(parents=True, exist_ok=True)
        log = wd / "harness.log"
        env = dict(os.environ)
        env.setdefault("PORT_OFF", "0")
        cmd = [sys.executable, str(HARNESS), "--shim", str(a.shim),
               "--work", str(wd / "data"), "--cuts", str(a.cuts), "--seed", str(seed)]
        t0 = time.time()
        rc = None
        with open(log, "wb") as lf:
            try:
                p = subprocess.Popen(cmd, stdout=lf, stderr=subprocess.STDOUT, env=env)
                rc = p.wait(timeout=a.timeout)
            except subprocess.TimeoutExpired:
                p.kill()
                try: p.wait(timeout=10)
                except Exception: pass
                rc = "TIMEOUT"
        dt = time.time() - t0
        tail = log.read_text(errors="replace").strip().splitlines()[-6:] if log.exists() else []
        results.append((seed, rc, round(dt, 1)))
        print(f"[seed {seed}] rc={rc} {dt:.1f}s :: {' | '.join(tail[-3:])}", flush=True)
    print("\n=== MATRIX SUMMARY ===", flush=True)
    for seed, rc, dt in results:
        print(f"seed {seed}: rc={rc} ({dt}s)", flush=True)
    bad = [s for s, rc, _ in results if rc != 0]
    print(f"FAIL_SEEDS={bad}", flush=True)
    return 1 if bad else 0

if __name__ == "__main__":
    sys.exit(main())

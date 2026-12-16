#!/usr/bin/env python3
"""Strengthen HIGH-1 evidence: concurrent COPY race with 400k rows."""
import subprocess, sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from diff_harness import E, wait_port, concurrent_copy_race

BIN = sys.argv[1]; PORT = 19285; WORK = sys.argv[2]
os.makedirs(WORK, exist_ok=True)
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}"],
                       stdout=open(os.path.join(WORK, "srv.log"), "w"), stderr=subprocess.STDOUT)
try:
    wait_port(PORT, srv)
    concurrent_copy_race(PORT, rounds=6, n=400_000)
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()

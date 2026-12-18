#!/usr/bin/env python3
"""Adversarial UNIQUE COPY timing: 1M distinct long text keys with a long
shared prefix (hash + sort stress), ascending then descending input."""
import subprocess, sys, os, time, io
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from diff_harness import E, wait_port, fresh

BIN = sys.argv[1]; PORT = 19284; WORK = sys.argv[2]
os.makedirs(WORK, exist_ok=True)
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}"],
                       stdout=open(os.path.join(WORK, "srv.log"), "w"), stderr=subprocess.STDOUT)
try:
    wait_port(PORT, srv)
    e = E(PORT)
    pre = "x" * 200
    for label, order in [("asc", range(1_000_000)), ("desc", range(999_999, -1, -1))]:
        t = f"adv_{label}"
        fresh(e, t, f"CREATE TABLE {t} (s TEXT, v LONG)", f"CREATE UNIQUE INDEX uq_{t} ON {t} (s)")
        buf = io.StringIO()
        for i in order:
            buf.write(f"{pre}{i:07d},{i}\n")
        txt = buf.getvalue(); buf.close()
        t0 = time.perf_counter()
        st = e.copy(t, txt)
        dt = time.perf_counter() - t0
        cnt = e.q(f"SELECT count(*) FROM {t}")[0][0]
        print(f"ADV {label}: st={st} wall={dt:.2f}s cnt={cnt} ({cnt/dt:,.0f} rows/s)", flush=True)
        r = e.ex(f"INSERT INTO {t} VALUES ('{pre}0000123', 1)")
        print(f"ADV {label} dup-probe: {r[0]} (expect err_uq)", flush=True)
    e.c.close()
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()

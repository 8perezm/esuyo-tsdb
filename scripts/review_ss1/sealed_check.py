#!/usr/bin/env python3
"""review_ss1: reader correctness on sealed/compressed/clustered partitions
with .checksums sidecars, plus admin verify-data rc.

Usage: sealed_check.py <binary> <port>
Prints RESULT json; exit 0 iff all checks pass.
"""
import json
import pathlib
import shutil
import subprocess
import sys
import time

import psycopg

BIN = sys.argv[1]
PORT = int(sys.argv[2])
ROOT = pathlib.Path("/dev/shm/review-ss1-sealed")
DATA = ROOT / "data"
PW = ROOT / "pw.txt"
R = {"checks": 0, "fail": 0}


def ck(name, cond, detail=""):
    R["checks"] += 1
    if not cond:
        R["fail"] += 1
    print(f"{'PASS' if cond else 'FAIL'} {name} {detail}", flush=True)


def conn():
    return psycopg.connect(f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo "
                           f"password=ReviewPassw0rd! connect_timeout=10", autocommit=True)


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    PW.write_text("ReviewPassw0rd!\n"); PW.chmod(0o600)
    shutil.rmtree(DATA, ignore_errors=True); DATA.mkdir(parents=True)
    lf = open(ROOT / "server.log", "wb")
    p = subprocess.Popen([BIN, "--data-dir", str(DATA), "--listen", f"127.0.0.1:{PORT}",
                          "--auth", "scram", "--password-file", str(PW), "--user", "esuyo",
                          "--wal-sync", "batch", "--statement-timeout-ms", "60000"],
                         stdout=lf, stderr=lf, stdin=subprocess.DEVNULL)
    try:
        t0 = time.time()
        while time.time() - t0 < 90:
            if p.poll() is not None:
                raise RuntimeError(f"server exited {p.returncode}")
            try:
                c = conn(); c.execute("SELECT 1").fetchone(); c.close(); break
            except Exception:
                time.sleep(0.3)
        c = conn()
        c.execute("CREATE TABLE s (ts TIMESTAMP, id BIGINT, sym SYMBOL, px DOUBLE, qty BIGINT, "
                  "amt BIGINT) CLUSTER BY (sym)")
        with c.cursor() as cur:
            with cur.copy("COPY s (ts,id,sym,px,qty,amt) FROM STDIN") as cp:
                for i in range(1, 5001):
                    cp.write_row(("2026-12-11 10:00:00", i, f"S{i%13}", i + 0.5, i, i * 10))
        ck("seed_count_5000", c.execute("SELECT COUNT(*) FROM s").fetchone()[0] == 5000)
        # CLUSTER BY + SEAL + COMPRESS on the filled partition
        try:
            c.execute("SEAL TABLE s FOR DATE '2026-12-11'")
            ck("seal_ok", True)
        except Exception as e:
            ck("seal_ok", False, str(e)[:200])
        # COMPRESS never closes the NEWEST open partition: add a later-date
        # row so 2026-12-11 is no longer newest, then compress it.
        c.execute("INSERT INTO s VALUES ('2026-12-12 10:00:00', 99999, 'S0', 1.5, 99999, 999990)")
        try:
            c.execute("COMPRESS TABLE s FOR DATE '2026-12-11'")
            ck("compress_ok", True)
        except Exception as e:
            ck("compress_ok", False, str(e)[:200])
        n = c.execute("SELECT COUNT(*) FROM s WHERE ts < '2026-12-12'").fetchone()[0]
        ck("count_after_seal_compress", n == 5000, f"n={n}")
        rows = c.execute("SELECT ts,id,sym,px,qty,amt FROM s WHERE ts < '2026-12-12' "
                         "ORDER BY id LIMIT 5000").fetchall()
        ck("all_rows_complete", len(rows) == 5000 and all(
            len(r) == 6 and all(v is not None for v in r) and r[4] == r[1] and r[5] == r[1] * 10
            for r in rows), f"rows={len(rows)}")
        # LATEST ON / SAMPLE BY / aggregate on compressed generation
        for name, sql in (
            ("latest", "SELECT id FROM s LATEST ON ts PARTITION BY sym"),
            ("sample", "SELECT ts, COUNT(*) FROM s SAMPLE BY 1m"),
            ("agg", "SELECT sym, COUNT(*), SUM(qty) FROM s GROUP BY sym"),
        ):
            try:
                rr = c.execute(sql).fetchall()
                ck(name + "_no_error", True, f"rows={len(rr)}")
            except Exception as e:
                ck(name + "_no_error", False, str(e)[:200])
        c.close()
        # checksums sidecar must exist after SEAL
        sidecars = list(DATA.rglob("*.checksums"))
        ck("checksums_sidecar_exists", len(sidecars) > 0, f"n={len(sidecars)}")
        # verify-data rc (stop server first for a clean stopped-dir check)
        p.terminate()
        try: p.wait(timeout=20)
        except Exception: p.kill(); p.wait(timeout=10)
        vr = subprocess.run([BIN, "admin", "verify-data", str(DATA)],
                            capture_output=True, text=True, timeout=300)
        ck("verify_data_rc0", vr.returncode == 0,
           (vr.stdout.strip().splitlines() or [vr.stderr[:200]])[-1][:200])
    finally:
        if p.poll() is None:
            p.terminate()
            try: p.wait(timeout=20)
            except Exception: p.kill(); p.wait(timeout=10)
    print("RESULT " + json.dumps(R), flush=True)
    return 0 if R["fail"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())

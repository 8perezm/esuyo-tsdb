#!/usr/bin/env python3
"""verify-data negative control: clean tree rc=0, bit-flipped sealed column rc=1.
Usage: verifydata_negctl.py <esuyo-server-bin> <work-dir>
Prints N (partitions/sidecars examined). Exit 0 iff the control behaves.
"""
import pathlib
import shutil
import subprocess
import sys
import time

import psycopg

BIN = sys.argv[1]
WORK = pathlib.Path(sys.argv[2]);
WORK.mkdir(parents=True, exist_ok=True)
PORT = 22848


def wait_up(proc, timeout=120):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited rc={proc.returncode}")
        try:
            c = psycopg.connect(f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo connect_timeout=3",
                                  autocommit=True)
            c.execute("SELECT 1")
            c.close()
            return
        except Exception:
            time.sleep(0.25)
    raise RuntimeError("server not up")


def verify_data(data):
    p = subprocess.run([BIN, "admin", "verify-data", str(data)],
                       capture_output=True, text=True, timeout=300)
    return p.returncode, (p.stdout + p.stderr).strip()[-400:]


def main():
    data = WORK / "data"
    shutil.rmtree(WORK, ignore_errors=True)
    WORK.mkdir(parents=True)
    proc = subprocess.Popen([BIN, "--data-dir", str(data), "--listen", f"127.0.0.1:{PORT}",
                             "--auth", "trust"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_up(proc)
        c = psycopg.connect(f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo", autocommit=True)
        c.execute("CREATE TABLE nc (ts TIMESTAMP, sym SYMBOL, id BIGINT, v BIGINT) CLUSTER BY (sym)")
        c.execute("INSERT INTO nc VALUES ('2026-12-11 10:00:00','A',1,12345),('2026-12-11 10:01:00','A',2,67890)")
        # SEAL so a checksum sidecar exists for the column files.
        try:
            c.execute("SEAL TABLE nc")
        except Exception as e:
            print(f"SEAL failed (continuing): {e}")
        c.close()
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=20)
            except Exception:
                proc.kill(); proc.wait(timeout=10)
    sidecars = list(data.rglob(".checksums*"))
    cols = [p for p in data.rglob("v") if p.is_file() and p.stat().st_size > 8]
    cols.sort(key=lambda p: -p.stat().st_size)
    rc_clean, out_clean = verify_data(data)
    print(f"verifydata-negctl: sidecars={len(sidecars)} cols={len(cols)}")
    print(f"verifydata-negctl: clean rc={rc_clean} out={out_clean}")
    if rc_clean != 0:
        print("NEGCTL RESULT: FAIL (clean tree not rc=0)")
        return 1
    if not cols:
        print("NEGCTL RESULT: FAIL (no column file to corrupt; N=0 proves nothing)")
        return 1
    target = cols[0]
    b = bytearray(target.read_bytes())
    if len(b) <= 8:
        print(f"NEGCTL RESULT: FAIL (column file too small: {len(b)} bytes)")
        return 1
    b[0] ^= 0xFF
    target.write_bytes(b)
    rc_bad, out_bad = verify_data(data)
    print(f"verifydata-negctl: after bit flip rc={rc_bad} out={out_bad}")
    if rc_bad == 0:
        print("NEGCTL RESULT: FAIL (verify-data accepted a bit-flipped column)")
        return 1
    print("NEGCTL RESULT: PASS (verify-data can fail; clean rc=0, corrupt rc=1)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

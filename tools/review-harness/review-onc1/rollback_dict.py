#!/usr/bin/env python3
"""Does UPDATE..RETURNING of a new symbol, rolled back, poison the live
dictionary on the leader only?  Runs a 3-node Raft cluster with one binary,
executes BEGIN; UPDATE..SET sym='RBNEW' RETURNING sym; ROLLBACK; then a
committed new-symbol write, and compares the three nodes' sym files.

Usage: rollback_dict.py --binary BIN --base-port P --out DIR
"""
import argparse
import pathlib
import shutil
import subprocess
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import psycopg
import rutil as ru

ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True)
ap.add_argument("--base-port", type=int, required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()
root = pathlib.Path(a.out)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True, exist_ok=True)
secret = root / "secret.txt"
secret.write_bytes(b"onc1-rb-secret\n")
PG = {i: a.base_port + i for i in (1, 2, 3)}
RF = {i: a.base_port + 10 + i for i in (1, 2, 3)}


def args(i):
    x = [a.binary, "--data-dir", str(root / f"n{i}"), "--listen", f"127.0.0.1:{PG[i]}",
         "--auth", "trust", "--user", "esuyo", "--max-connections", "20",
         "--raft-id", str(i), "--raft-listen", f"127.0.0.1:{RF[i]}",
         "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
         "--raft-read-mode", "readindex", "--cluster-secret-file", str(secret)]
    for j in (1, 2, 3):
        x += ["--raft-peer", f"{j}=127.0.0.1:{PG[j]}@127.0.0.1:{RF[j]}"]
    return x


def leader():
    end = time.time() + 90
    while time.time() < end:
        for i in (1, 2, 3):
            r = subprocess.run([a.binary, "admin", "--addr", f"127.0.0.1:{RF[i]}",
                                "status", "--cluster-secret-file", str(secret)],
                               capture_output=True, text=True, timeout=8)
            if "raft_state=leader" in r.stdout:
                return i
        time.sleep(0.4)
    return None


def con(i):
    return psycopg.connect(f"host=127.0.0.1 port={PG[i]} user=esuyo dbname=esuyo",
                           autocommit=True, connect_timeout=5)


def symbytes(i):
    p = root / f"n{i}" / "sym"
    return p.read_bytes() if p.exists() else b""


procs = {}
fails = []
try:
    for i in (1, 2, 3):
        procs[i] = ru.spawn(args(i), root / f"s{i}.log")
    ld = leader()
    assert ld, "no leader"
    with con(ld) as c:
        c.execute("CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, "
                  "PRIMARY KEY(qty))")
        c.execute("INSERT INTO kt VALUES ('2026-12-08 10:00:00','BASE',1.0,0)")
    time.sleep(3)
    base = [symbytes(i) for i in (1, 2, 3)]
    ru.log(f"BASE sym_equal={len(set(base))==1} lens={[len(x) for x in base]}")
    with con(ld) as c:
        c.execute("BEGIN")
        try:
            cur = c.execute("UPDATE kt SET sym='RBNEW' WHERE qty=0 RETURNING sym")
            ru.log(f"RB RETURNING={ru.norm_row(cur.fetchone()) if cur else None}")
        except Exception as e:
            ru.log(f"RB UPDATE error {type(e).__name__}: {str(e)[:120]}")
        c.execute("ROLLBACK")
        got = c.execute("SELECT sym FROM kt WHERE qty=0").fetchone()[0]
        ru.log(f"AFTER ROLLBACK sym={got!r}")
    time.sleep(3)
    ru.log(f"POST-RB sym_equal={len(set(symbytes(i) for i in (1,2,3)))==1} "
           f"lens={[len(symbytes(i)) for i in (1,2,3)]}")
    with con(ld) as c:
        c.execute("INSERT INTO kt VALUES ('2026-12-08 12:00:00','AFTERNEW',1.0,5)")
    time.sleep(3)
    eq = len(set(symbytes(i) for i in (1, 2, 3))) == 1
    ru.log(f"POST-COMMIT sym_equal={eq} lens={[len(symbytes(i)) for i in (1,2,3)]}")
    if not eq:
        fails.append("dictionary diverged after rolled-back RETURNING + committed write")
    # rows must still match rows
    rows = [ru.dump_table(con(i), "SELECT qty, sym FROM kt ORDER BY qty") for i in (1, 2, 3)]
    if not (rows[0] == rows[1] == rows[2]):
        fails.append("rows diverged")
finally:
    for p in procs.values():
        ru.terminate(p)
ru.log(f"RB_DICT fails={fails}")
ru.log("RESULT " + ("PASS" if not fails else "FAIL_DIVERGENCE"))
with open(root / "result.txt", "w", encoding="utf-8") as f:
    f.write(f"fails={fails}\n")
sys.exit(0)

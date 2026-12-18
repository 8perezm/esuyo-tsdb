#!/usr/bin/env python3
"""Negative control for the job-9 soak's two oracles.

1. model-vs-DB comparison must FAIL when one expected row is deliberately wrong.
2. admin verify-data must FAIL on a deliberately bit-flipped column file that
   has a .checksums sidecar.
Prints the number of cases actually examined (N) for each oracle.
"""
import os, pathlib, shutil, subprocess, sys, time
import psycopg

BIN = sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser("~/bench/wt-job9-srv/target/release/esuyo-server")
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 22600
WORK = pathlib.Path(os.path.expanduser("~/bench/wt-job9-srv/negctl")).resolve()
shutil.rmtree(WORK, ignore_errors=True)
WORK.mkdir(parents=True)


def conn(port, user="esuyo", pw="SoakPassw0rd!"):
    return psycopg.connect(f"host=127.0.0.1 port={port} user={user} dbname=esuyo password={pw} connect_timeout=5",
                           autocommit=True)


def fetch(port):
    out = {}
    with conn(port) as c:
        for i, q, a in c.execute("SELECT id, qty, amt FROM m ORDER BY id"):
            out[int(i)] = (int(q), int(a))
    return out


def compare(got, want):
    missing = sorted(set(want) - set(got))
    extra = sorted(set(got) - set(want))
    wrong = [i for i in want if i in got and want[i] != got[i]]
    return len(missing) + len(extra) + len(wrong), missing[:3], extra[:3], wrong[:3]


def admin(*args):
    p = subprocess.run([str(BIN), "admin", *map(str, args)], capture_output=True, text=True, timeout=300)
    return p.returncode, (p.stdout + p.stderr).strip()


# ---- oracle 1: model comparison ----
rows = fetch(PORT)
N = len(rows)
print(f"model-oracle: examined N={N} rows from live port {PORT}")
assert N > 0, "negative control is vacuous: no rows to compare"
bad = dict(rows)
k = max(bad)
q, a = bad[k]
bad[k] = (q + 777, a + 777)
n, miss, extra, wrong = compare(rows, bad)
print(f"model-oracle: injected 1 wrong row id={k}; detected={n} missing={miss} extra={extra} wrong={wrong}")
if n != 1:
    print("FAIL: model oracle did not detect exactly the injected discrepancy")
    sys.exit(1)
print("model-oracle: PASS (oracle can fail)")

# ---- oracle 2: verify-data on a bit-flipped column file ----
d = WORK / "data"
p = subprocess.Popen([str(BIN), "--data-dir", str(d), "--listen", "127.0.0.1:22648", "--auth", "trust"],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
try:
    t0 = time.time()
    while time.time() - t0 < 60:
        try:
            with psycopg.connect("host=127.0.0.1 port=22648 user=esuyo dbname=esuyo connect_timeout=1", autocommit=True) as c:
                c.execute("SELECT 1")
            break
        except Exception:
            time.sleep(0.2)
    with conn(22648, pw="") as c:
        c.execute("CREATE TABLE nc (ts TIMESTAMP, sym SYMBOL, id BIGINT, v BIGINT) CLUSTER BY (sym)")
        c.execute("INSERT INTO nc VALUES ('2026-12-11 10:00:00','A',1,12345),('2026-12-11 10:01:00','A',2,67890)")
        try:
            c.execute("SEAL TABLE nc")
            print("verify-oracle: SEAL TABLE nc issued")
        except psycopg.Error as e:
            print("verify-oracle: SEAL not available:", str(e).strip().splitlines()[0])
finally:
    if p.poll() is None:
        p.terminate()
        try: p.wait(timeout=20)
        except Exception:
            p.kill(); p.wait(timeout=10)
sids = sorted(d.rglob(".checksums*"))
cols = [p for p in d.rglob("v") if p.is_file()]
print(f"verify-oracle: sidecars={len(sids)} v-columns={len(cols)}")
rc0, out0 = admin("verify-data", str(d))
print(f"verify-oracle: clean rc={rc0} out={out0[-300:]}")
if cols and sids:
    victim = cols[0]
    b = bytearray(victim.read_bytes())
    b[0] ^= 0xFF
    victim.write_bytes(b)
    rc1, out1 = admin("verify-data", str(d))
    print(f"verify-oracle: after bit flip rc={rc1} out={out1[-500:]}")
    if rc1 == 0:
        print("FAIL: verify-data accepted a bit-flipped column with a sidecar")
        sys.exit(2)
    print("verify-oracle: PASS (oracle can fail)")
else:
    print("verify-oracle: INCONCLUSIVE (no sidecar; needs checkpoint/SEAL support)")
shutil.rmtree(WORK, ignore_errors=True)

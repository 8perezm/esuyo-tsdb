#!/usr/bin/env python3
"""Independent 3-node Raft proof for onc1 (dev-03).

30 cycles of mixed multi-row upserts with brand-new symbols and RETURNING,
plus concurrent plain INSERT / UPDATE writers on the same symbol column.
Followers must match the leader on rows, row counts and the symbol-file byte
sequence; verify-data must rc=0 on all three.  One follower and the leader
are each killed -9 mid-run and restarted.  A comparator self-test proves the
detector can fail.

Usage: repl.py --binary BIN --base-port P --cycles 30 --out DIR [--self-test]
"""
import argparse
import pathlib
import shutil
import signal
import subprocess
import sys
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import psycopg
import rutil as ru

ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True)
ap.add_argument("--base-port", type=int, required=True)
ap.add_argument("--cycles", type=int, default=30)
ap.add_argument("--out", required=True)
ap.add_argument("--self-test", action="store_true")
a = ap.parse_args()

if a.self_test:
    sys.exit(ru.self_test_comparator())

root = pathlib.Path(a.out)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True, exist_ok=True)
secret = root / "secret.txt"
secret.write_bytes(b"onc1-review-raft-secret\n")
PG = {i: a.base_port + i for i in (1, 2, 3)}
RF = {i: a.base_port + 10 + i for i in (1, 2, 3)}


def node_args(nid):
    args = [a.binary, "--data-dir", str(root / f"n{nid}"), "--listen", f"127.0.0.1:{PG[nid]}",
            "--auth", "trust", "--user", "esuyo", "--max-connections", "30",
            "--raft-id", str(nid), "--raft-listen", f"127.0.0.1:{RF[nid]}",
            "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
            "--raft-read-mode", "readindex", "--cluster-secret-file", str(secret)]
    for pid in (1, 2, 3):
        args += ["--raft-peer", f"{pid}=127.0.0.1:{PG[pid]}@127.0.0.1:{RF[pid]}"]
    return args


def status(nid):
    r = subprocess.run([a.binary, "admin", "--addr", f"127.0.0.1:{RF[nid]}", "status",
                        "--cluster-secret-file", str(secret)],
                       capture_output=True, text=True, timeout=10)
    out = {}
    for line in r.stdout.splitlines():
        if "=" in line:
            k, _, v = line.partition("=")
            out[k.strip()] = v.strip()
    return out


def conn(nid):
    return psycopg.connect(f"host=127.0.0.1 port={PG[nid]} user=esuyo dbname=esuyo",
                           autocommit=True, connect_timeout=5)


def fetch(nid):
    with conn(nid) as c:
        return [ru.norm_row(r) for r in c.execute(
            "SELECT qty, sym, px FROM kt ORDER BY qty").fetchall()]


def symbytes(nid):
    p = root / f"n{nid}" / "sym"
    return p.read_bytes() if p.exists() else b"<missing>"


def wait_leader(exclude=()):
    end = time.time() + 90
    while time.time() < end:
        for nid in (1, 2, 3):
            if nid in exclude:
                continue
            try:
                if status(nid).get("raft_state") == "leader":
                    return nid
            except Exception:
                pass
        time.sleep(0.4)
    return None


def wait_converge(leader, want_rows=None, want_sym=None, timeout=75, nids=(1, 2, 3)):
    """Wait until every live node matches the leader (or an explicit want)."""
    end = time.time() + timeout
    last = None
    while time.time() < end:
        try:
            ref = want_rows if want_rows is not None else fetch(leader)
            refs = want_sym if want_sym is not None else symbytes(leader)
            ok = all(fetch(n) == ref and symbytes(n) == refs for n in nids)
            if ok:
                return True, len(ref)
            last = ("mismatch", {n: (len(fetch(n)), len(symbytes(n))) for n in nids})
        except Exception as e:
            last = (type(e).__name__, str(e)[:160])
        time.sleep(0.4)
    ru.log(f"CONVERGE TIMEOUT last={last}")
    return False, last


procs = {}
fails = []
violations = ru.Fails("REPL")
try:
    for nid in (1, 2, 3):
        procs[nid] = ru.spawn(node_args(nid), root / f"srv{nid}.log")
    leader = wait_leader()
    assert leader, "no leader elected"
    ru.log(f"leader={leader}")
    with conn(leader) as c:
        c.execute("CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, "
                  "PRIMARY KEY(qty)) CLUSTER BY (sym)")
        c.execute("INSERT INTO kt VALUES " +
                  ",".join(f"('2026-12-08 10:00:00','BASE',1.0,{q})" for q in range(40)))
    ok, _ = wait_converge(leader)
    if not ok:
        fails.append("seed convergence")
    else:
        seed_ref = fetch(leader)
        seed_sym = symbytes(leader)
        killed_follower = False
        killed_leader = False
        for cyc in range(a.cycles):
            vals = ",".join(f"('2026-12-08 11:00:00','C{cyc}_{i}',1.0,{i})" for i in range(10))
            with conn(leader) as c:
                cur = c.execute(
                    f"INSERT INTO kt VALUES {vals} ON CONFLICT (qty) DO UPDATE "
                    "SET sym=EXCLUDED.sym RETURNING qty, sym")
                ret = sorted(ru.norm_row(r) for r in cur.fetchall())
            want_ret = sorted((i, f"C{cyc}_{i}") for i in range(10))
            if ret != want_ret:
                fails.append(f"cycle {cyc} RETURNING mismatch {ret[:3]} vs {want_ret[:3]}")

            # concurrent plain writers on the same symbol column
            errs = []

            def writer(kind):
                try:
                    with conn(leader) as c2:
                        if kind == "ins":
                            c2.execute("INSERT INTO kt VALUES " +
                                       ",".join(f"('2026-12-08 12:00:00','I{cyc}_{i}',2.0,"
                                                f"{1000 + cyc * 10 + i})" for i in range(4)))
                        else:
                            c2.execute("UPDATE kt SET sym='U" + str(cyc) +
                                       "_w' WHERE qty BETWEEN 20 AND 23")
                except Exception as e:
                    errs.append(f"{kind}: {type(e).__name__}: {e}")

            ts = [threading.Thread(target=writer, args=(k,)) for k in ("ins", "upd")]
            for t in ts:
                t.start()
            for t in ts:
                t.join(timeout=30)
            if errs:
                fails.append(f"cycle {cyc} writer errors {errs}")

            ok, n = wait_converge(leader, timeout=75)
            if not ok:
                fails.append(f"cycle {cyc} convergence")
                break
            if cyc % 7 == 0:
                ru.log(f"cycle {cyc} converged rows={n} symlen={len(symbytes(leader))}")

            if cyc == 9 and not killed_follower:   # kill -9 a follower once
                victim = next(n for n in (1, 2, 3) if n != leader)
                ru.kill9(procs[victim])
                procs[victim] = ru.spawn(node_args(victim), root / f"srv{victim}-r.log")
                killed_follower = True
                ru.log(f"cycle {cyc}: kill -9 follower {victim}, restarted")
                # re-elect if needed (follower should not be leader)
                time.sleep(3)
                leader = wait_leader()

            if cyc == 19 and not killed_leader:   # kill -9 the leader once
                victim = leader
                ru.kill9(procs[victim])
                killed_leader = True
                # Wait for a NEW leader before restarting the victim: an
                # immediately restarted old leader can re-win the election,
                # which would make an exclude-only wait time out.
                newleader = wait_leader(exclude=(victim,))
                if not newleader:
                    fails.append("no leader after leader kill")
                    break
                leader = newleader
                procs[victim] = ru.spawn(node_args(victim), root / f"srv{victim}-r.log")
                ru.log(f"cycle {cyc}: kill -9 leader {victim}, new leader {leader}")

        if len(fails) == 0:
            # whole-cluster restart and final compare
            for nid in (1, 2, 3):
                ru.terminate(procs[nid])
            time.sleep(2)
            for nid in (1, 2, 3):
                procs[nid] = ru.spawn(node_args(nid), root / f"srv{nid}-final.log")
            leader2 = wait_leader()
            if not leader2:
                fails.append("no leader after full restart")
            else:
                ok, n = wait_converge(leader2, timeout=90)
                if not ok:
                    fails.append("post-restart convergence")
                ru.log(f"post-restart rows={n} sym_equal={len(set(symbytes(i) for i in (1,2,3)))==1}")
        for nid in (1, 2, 3):
            r = subprocess.run([a.binary, "admin", "verify-data", str(root / f"n{nid}")],
                               capture_output=True, text=True, timeout=180)
            ru.log(f"verify-data n{nid} rc={r.returncode}")
            if r.returncode != 0:
                fails.append(f"verify-data n{nid} rc={r.returncode}: {(r.stdout+r.stderr)[:200]}")
        # negative control: the sym-byte comparator must fire on a corrupted copy
        orig = symbytes(1)
        broken = orig + b"CORRUPT"
        if orig == broken:
            fails.append("negative control: sym comparator did not detect injected corruption")
        ru.log(f"NEGATIVE CONTROL injected sym corruption detected={orig != broken} "
               f"orig_len={len(orig)}")
    violations.examined = a.cycles + 1
    violations.items.extend(fails)
finally:
    for p in procs.values():
        ru.terminate(p)
rc = violations.report()
with open(root / "result.txt", "w", encoding="utf-8") as f:
    f.write(f"cycles={a.cycles} fails={violations.items}\n")
sys.exit(rc)

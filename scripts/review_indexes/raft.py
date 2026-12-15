#!/usr/bin/env python3
"""3-node Raft: CREATE/DROP/UNIQUE index replication, failover, restart."""
import argparse
import pathlib
import subprocess
import sys
import time

from lib import Server, BIN, WORK, cu, q, one, try_sql, accept, sorted_rows

V = []


def check(name, cond, detail=""):
    print(("[PASS] " if cond else "[FAIL] ") + name + " " + detail, flush=True)
    if not cond:
        V.append(f"{name}: {detail}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=None)
    args = ap.parse_args()
    WORK.mkdir(parents=True, exist_ok=True)
    secret = WORK / "raft-secret.txt"
    secret.write_bytes(b"review-indexes-raft-secret\n")
    ports = cu.free_ports(7)
    pg = ports[:3]
    raft = ports[3:6]
    peers = [f"{i+1}=127.0.0.1:{pg[i]}@127.0.0.1:{raft[i]}" for i in range(3)]
    nodes = {}
    for i in range(3):
        extra = ["--raft-id", str(i+1), "--raft-listen", f"127.0.0.1:{raft[i]}",
                 "--raft-election-timeout-ms", "1000-2000",
                 "--raft-heartbeat-ms", "150", "--raft-read-mode", "readindex",
                 "--cluster-secret-file", str(secret)]
        for p in peers:
            extra += ["--raft-peer", p]
        nodes[i+1] = Server(f"raft-{i+1}", port=pg[i], extra_args=extra).wait_ready()
    conns = {i: nodes[i].conn() for i in nodes}
    rep = (WORK / "raft-report.log").open("w")

    def note(s):
        rep.write(s + "\n")
        rep.flush()

    def status(nid):
        p = subprocess.run([str(BIN), "admin", "--addr", f"127.0.0.1:{raft[nid-1]}",
                            "status", "--cluster-secret-file", str(secret)],
                           capture_output=True, text=True, timeout=10)
        d = {}
        for line in p.stdout.splitlines():
            if "=" in line:
                k, _, v = line.partition("=")
                d[k.strip()] = v.strip()
        return d

    def leader(exclude=()):
        deadline = time.time() + 25
        while time.time() < deadline:
            for nid in nodes:
                if nid in exclude or not nodes[nid].alive():
                    continue
                try:
                    if status(nid).get("raft_state") == "leader":
                        return nid
                except Exception:
                    pass
            time.sleep(0.2)
        return None

    def idx_names(nid, table="t"):
        return sorted(r[0] for r in q(conns[nid],
            f"SELECT indexname FROM pg_indexes WHERE tablename='{table}'"))

    def converge(idx, timeout=25):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if all(idx_names(n) == idx and
                   sorted_rows(q(conns[n], "SELECT a, v FROM t")) ==
                   sorted_rows(q(conns[idx[0]], "SELECT a, v FROM t"))
                   for n in nodes if nodes[n].alive()):
                return True
            time.sleep(0.2)
        return False

    try:
        lid = leader()
        check("raft leader elected", lid is not None, str(lid))
        if lid is None:
            return 1
        note(f"initial leader={lid}")
        lc = conns[lid]
        accept(lc, "CREATE TABLE t (a LONG, v LONG)")
        accept(lc, "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
        time.sleep(1)
        check("initial rows replicated", all(
            one(conns[n], "SELECT count(*) FROM t") == 3 for n in nodes),
            str([one(conns[n], "SELECT count(*) FROM t") for n in nodes]))

        # CREATE UNIQUE INDEX on the Raft leader must reach every node.
        accept(lc, "CREATE UNIQUE INDEX uq ON t (a)")
        time.sleep(1.5)
        check("unique index replicated to 3 nodes",
              all("uq" in idx_names(n) for n in nodes),
              str({n: idx_names(n) for n in nodes}))
        e = try_sql(lc, "INSERT INTO t VALUES (1, 99)")
        check("raft leader enforces unique", not e[0] and e[1].code == "23505", repr(e[1]))
        accept(lc, "INSERT INTO t VALUES (4, 40)")
        time.sleep(1)
        check("fresh row replicated", all(one(conns[n], "SELECT count(*) FROM t") == 4
                                           for n in nodes))

        # DROP INDEX on leader reaches all nodes.
        accept(lc, "DROP INDEX uq")
        time.sleep(1.5)
        check("drop index replicated", all("uq" not in idx_names(n) for n in nodes),
              str({n: idx_names(n) for n in nodes}))
        accept(lc, "CREATE UNIQUE INDEX uq ON t (a)")
        time.sleep(1.5)

        # Kill the leader: automatic election, UNIQUE survives failover.
        note(f"killing leader {lid}")
        conns[lid].close()
        nodes[lid].kill()
        newlid = leader(exclude=(lid,))
        check("new leader elected after kill", newlid is not None, str(newlid))
        if newlid is not None:
            note(f"new leader={newlid}")
            check("uq survives failover", "uq" in idx_names(newlid), repr(idx_names(newlid)))
            e = try_sql(conns[newlid], "INSERT INTO t VALUES (1, 88)")
            check("unique enforced after raft failover",
                  not e[0] and e[1].code == "23505", repr(e[1]))
            check("no dup after failover",
                  one(conns[newlid], "SELECT count(*) FROM t WHERE a = 1") == 1)
            accept(conns[newlid], "INSERT INTO t VALUES (5, 50)")
            time.sleep(1)
            alive = [n for n in nodes if nodes[n].alive()]
            check("new write replicated",
                  all(one(conns[n], "SELECT count(*) FROM t WHERE a=5") == 1 for n in alive),
                  str(alive))

        # Restart the old leader: it must catch up, not resurrect stale state.
        conns[lid] = nodes[lid].restart()
        time.sleep(2)
        check("old leader caught up", one(conns[lid], "SELECT count(*) FROM t") == 5,
              str(one(conns[lid], "SELECT count(*) FROM t")))
        check("old leader index converged", "uq" in idx_names(lid), repr(idx_names(lid)))
        e = try_sql(conns[lid], "INSERT INTO t VALUES (2, 999)")
        note(f"write to restarted old leader: ok={e[0]} res={e[1]!r}")

        # Snapshot install path (if available in this build).
        cur_leader = leader()
        if cur_leader:
            out = subprocess.run([str(BIN), "admin", "--addr",
                                  f"127.0.0.1:{raft[cur_leader-1]}", "snapshot",
                                  "--cluster-secret-file", str(secret)],
                                 capture_output=True, text=True, timeout=60)
            note(f"snapshot admin: rc={out.returncode} {out.stdout[:200]} {out.stderr[:200]}")
            check("snapshot command accepted", out.returncode == 0,
                  out.stdout + out.stderr)
    except Exception as ex:
        import traceback
        tb = traceback.format_exc()
        V.append("exception: " + tb[-800:])
        note(tb)
        print(tb, flush=True)
    finally:
        rep.close()
        for n in nodes:
            try:
                conns[n].close()
            except Exception:
                pass
        for n in nodes:
            nodes[n].stop()
    print(f"violations={len(V)}", flush=True)
    for v in V:
        print("  -", v, flush=True)
    return 1 if V else 0


if __name__ == "__main__":
    sys.exit(main())

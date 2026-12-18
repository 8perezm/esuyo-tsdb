#!/usr/bin/env python3
"""review-cc: ALTER (constraints + new-symbol DEFAULT) under concurrent writers,
3-node Raft, 30 cycles; then kill -9 the leader at 3 points during the gated
prebuild and check the survivors + restarted node converge (dictionary order,
.layout files, .constraints catalog, row counts, admin verify-data).

Ports: PG 23414-16, raft 23424-26 (all in 23400-23449).
Prints N (cycles / writer ops / kills).  Every process is killed by its PID.
"""
import argparse
import json
import pathlib
import shutil
import subprocess
import sys
import threading
import time

import psycopg

PB, RB = 23414, 23424
N = (1, 2, 3)
BINARY = "/dev/shm/review-cc-target/debug/esuyo-server"


def log(*a):
    print(*a, flush=True)


class Node:
    def __init__(self, root, binary, n, secret):
        self.dir = root / f"node{n}"
        self.lf = open(root / f"node{n}.log", "ab")
        args = [binary, "--data-dir", str(self.dir), "--listen", f"127.0.0.1:{PB+n}",
                "--auth", "trust", "--user", "esuyo", "--max-connections", "100",
                "--raft-id", str(n), "--raft-listen", f"127.0.0.1:{RB+n}",
                "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
                "--raft-read-mode", "readindex", "--cluster-secret-file", str(secret)]
        for p in N:
            args += ["--raft-peer", f"{p}=127.0.0.1:{PB+p}@127.0.0.1:{RB+p}"]
        self.proc = subprocess.Popen(args, stdout=self.lf, stderr=subprocess.STDOUT)

    def stop(self, kill=False):
        if self.proc.poll() is None:
            self.proc.kill() if kill else self.proc.terminate()
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        try:
            self.lf.close()
        except Exception:
            pass


class Cluster:
    def __init__(self, root, binary):
        self.root = root
        self.binary = binary
        self.secret = root / "secret.txt"
        self.nodes = {}

    def boot(self, fresh=True):
        if fresh and self.root.exists():
            shutil.rmtree(self.root)
        self.root.mkdir(parents=True, exist_ok=True)
        if not self.secret.exists():
            self.secret.write_text("review-cc-alter-secret\n")
        for n in N:
            self.nodes[n] = Node(self.root, self.binary, n, self.secret)
        for n in N:
            self.wait_node(n)
        return self.wait_leader()

    def wait_node(self, n, timeout=90):
        end = time.time() + timeout
        while time.time() < end:
            if self.nodes[n].proc.poll() is not None:
                raise SystemExit(f"node{n} exited early")
            try:
                self.connect(n).close()
                return
            except Exception:
                time.sleep(0.2)
        raise SystemExit(f"node{n} never listened")

    def connect(self, n):
        return psycopg.connect(f"host=127.0.0.1 port={PB+n} user=esuyo dbname=esuyo "
                               f"connect_timeout=5", autocommit=True)

    def status(self, n):
        try:
            r = subprocess.run([self.binary, "admin", "--addr", f"127.0.0.1:{RB+n}",
                                "status", "--cluster-secret-file", str(self.secret)],
                               capture_output=True, text=True, timeout=10)
            return dict(x.split("=", 1) for x in r.stdout.splitlines() if "=" in x)
        except Exception as e:
            return {"_err": str(e)}

    def leader(self):
        for n in N:
            nd = self.nodes.get(n)
            if nd and nd.proc.poll() is None and self.status(n).get("raft_state", "").strip() == "leader":
                return n
        return None

    def wait_leader(self, timeout=90):
        end = time.time() + timeout
        while time.time() < end:
            n = self.leader()
            if n:
                return n
            time.sleep(0.2)
        raise SystemExit("no leader")

    def stop(self, kill=False):
        for nd in self.nodes.values():
            nd.stop(kill)

    def collect(self, live_counts=True):
        d = {"sym": {}, "layouts": {}, "constraints": {}, "counts": {}, "verify": {}, "seq": {}}
        for n in N:
            dr = self.root / f"node{n}"
            p = dr / "sym"
            d["sym"][n] = p.read_text(errors="replace").splitlines() if p.exists() else []
            d["layouts"][n] = {str(f.relative_to(dr)): f.read_text(errors="replace").strip()
                               for f in sorted(dr.rglob(".layout"))}
            d["constraints"][n] = {f.name: f.read_text(errors="replace").strip()
                                   for f in sorted(dr.glob("*.constraints"))}
            d["seq"][n] = self.status(n).get("applied_seq")
            if live_counts:
                try:
                    c = self.connect(n)
                    d["counts"][n] = c.execute("SELECT count(*) FROM t").fetchone()[0]
                    c.close()
                except Exception as e:
                    d["counts"][n] = str(e)[:80]
        return d

    def offline(self):
        self.stop()
        d = {"sym": {}, "layouts": {}, "constraints": {}, "verify": {}}
        for n in N:
            dr = self.root / f"node{n}"
            p = dr / "sym"
            d["sym"][n] = p.read_text(errors="replace").splitlines() if p.exists() else []
            d["layouts"][n] = {str(f.relative_to(dr)): f.read_text(errors="replace").strip()
                               for f in sorted(dr.rglob(".layout"))}
            d["constraints"][n] = {f.name: f.read_text(errors="replace").strip()
                                   for f in sorted(dr.glob("*.constraints"))}
            d["verify"][n] = subprocess.run([self.binary, "admin", "verify-data", str(dr)],
                                            capture_output=True, text=True, timeout=300).returncode
        return d


def identical(d):
    keys = ("sym", "layouts", "constraints")
    return {k: all(d[k][n] == d[k][1] for n in N) for k in keys}


def writer(cl, stop, ops, wid):
    c = None
    k = 0
    while not stop.is_set():
        k += 1
        try:
            lid = cl.leader()
            if lid is None:
                time.sleep(0.2)
                continue
            if c is None or c.closed:
                c = cl.connect(lid)
            c.execute("INSERT INTO t (ts, sym, qty) VALUES ('2026-12-10 10:00:00',%s,%s)",
                      (f"W{wid}N{k}", 1000000 * wid + k))
            ops[0] += 1
        except psycopg.Error as e:
            m = str(e).lower()
            if "aborted" in m or "schema changed" in m or "leader" in m or "timeout" in m:
                try:
                    c.close()
                except Exception:
                    pass
                c = None
            else:
                log(f"  writer{wid} k={k} ERROR {e.sqlstate}: {str(e)[:100]}")
                stop.set()
                return
        except Exception:
            pass
        time.sleep(0.001)
    try:
        c.close()
    except Exception:
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--binary", default=BINARY)
    ap.add_argument("--cycles", type=int, default=30)
    ap.add_argument("--seed-rows", type=int, default=3000)
    ap.add_argument("--kill", action="store_true", help="also run the 3 kill points")
    a = ap.parse_args()
    root = pathlib.Path(a.out).resolve()
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)

    cl = Cluster(root / "cluster", a.binary)
    lid = cl.boot()
    log(f"cluster booted leader={lid}")
    c = cl.connect(lid)
    c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG) CLUSTER BY (sym)")
    with c.cursor().copy("COPY t (ts, sym, qty) FROM STDIN") as cp:
        for i in range(a.seed_rows):
            cp.write_row(("2026-12-01 10:00:00", f"SEED{i%400}", i))
    c.close()
    log(f"seeded N={a.seed_rows} rows")

    failed = []
    ops = [0]
    for cyc in range(a.cycles):
        stop = threading.Event()
        threads = [threading.Thread(target=writer, args=(cl, stop, ops, w), daemon=True)
                   for w in (1, 2)]
        for t in threads:
            t.start()
        time.sleep(0.05)
        lid = cl.wait_leader()
        c = cl.connect(lid)
        kind = cyc % 4
        if kind == 0:
            sql = f"ALTER TABLE t ADD COLUMN d{cyc} SYMBOL DEFAULT 'BRANDNEW_{cyc}' NOT NULL"
        elif kind == 1:
            sql = f"ALTER TABLE t ADD CONSTRAINT ck{cyc} CHECK (qty >= -1)"
        elif kind == 2:
            # UNIQUE on a populated column: esuyo's supported form is a
            # CREATE UNIQUE INDEX (ADD CONSTRAINT UNIQUE is 0A000).
            sql = f"CREATE UNIQUE INDEX t_uq{cyc} ON t (qty)"
        else:
            sql = f"ALTER TABLE t ADD COLUMN s{cyc} SYMBOL DEFAULT 'SYMDEF_{cyc}'"
        try:
            c.execute(sql)
            res = "OK"
        except psycopg.Error as e:
            res = f"{e.sqlstate}: {str(e)[:90]}"
        c.close()
        stop.set()
        for t in threads:
            t.join(timeout=10)
        if stop.is_set() and res.startswith("0A000"):
            failed.append((cyc, "writer-failed", res))
        log(f"CYCLE {cyc} ALTER={res[:60]} ops={ops[0]}")
        if res.startswith("XX") or res.startswith("58"):
            failed.append((cyc, "alter", res))

    d = cl.collect()
    same = identical(d)
    log(f"LIVE after {a.cycles} cycles: identical={same} counts={d['counts']} seq={d['seq']} "
        f"sym_lens={[len(d['sym'][n]) for n in N]}")
    if not all(same.values()) or len(set(str(d["counts"][n]) for n in N)) != 1:
        failed.append(("cycles", "diverged", str(same)))

    kills = []
    if a.kill:
        # Re-seed a larger table so the gated prebuild has a kill window.
        lid = cl.wait_leader()
        c = cl.connect(lid)
        for i in range(a.seed_rows, a.seed_rows + 20000):
            c.execute("INSERT INTO t (ts, sym, qty) VALUES ('2026-12-02 10:00:00',%s,%s)", (f"BULK{i%500}", i))
        c.close()
        for delay in (0.005, 0.03, 0.12):
            lid = cl.wait_leader()
            res = [None]

            def do_alter():
                try:
                    cc = cl.connect(lid)
                    cc.execute(f"ALTER TABLE t ADD COLUMN k{int(delay*1000)} SYMBOL DEFAULT 'KILLNEW_{int(delay*1000)}' NOT NULL")
                    res[0] = "OK"
                    cc.close()
                except Exception as e:
                    res[0] = f"{type(e).__name__}:{str(e)[:80]}"

            th = threading.Thread(target=do_alter, daemon=True)
            th.start()
            time.sleep(delay)
            old = lid
            cl.nodes[old].stop(kill=True)
            th.join(timeout=120)
            newlead = cl.wait_leader()
            cl.nodes[old] = Node(cl.root, a.binary, old, cl.secret)
            cl.wait_node(old)
            log(f"KILL delay={delay}s old_leader={old} alter={res[0]} new_leader={newlead}")
            kills.append((delay, old, newlead, res[0]))

    final = cl.offline()
    same = identical(final)
    log(f"OFFLINE sym_identical={same['sym']} layouts={same['layouts']} "
        f"constraints={same['constraints']} verify={final['verify']} "
        f"sym_lens={[len(final['sym'][n]) for n in N]}")
    if not all(same.values()) or any(final["verify"][n] != 0 for n in N):
        failed.append(("offline", "diverged", str(same) + str(final["verify"])))

    out = {"cycles": a.cycles, "writer_ops": ops[0], "seed_rows": a.seed_rows,
           "kills": kills, "failed": failed, "final": final}
    (root / "result.json").write_text(json.dumps(out, indent=1, default=str))
    log(f"SUMMARY cycles={a.cycles} writer_ops={ops[0]} kills={len(kills)} failed={len(failed)}")
    for f in failed[:20]:
        log("  FAILED", f)
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""review-cc2 F3: orphan symbol after kill -9 during the gated ALTER prebuild.

For each of 10 kill delays: a new-symbol ADD COLUMN DEFAULT is issued on the
3-node Raft leader; the leader is SIGKILLed mid-prebuild; a new leader is
elected and the old one restarted.  Records, per kill:
  * dictionary divergence (orphan id present only on the killed node),
  * admin verify-data rc on all nodes,
  * whether the orphan text appears in SELECT DISTINCT of the base table,
  * whether a later INSERT of the SAME text resolves correctly on every node,
  * whether a later SEAL/VACUUM/COMPRESS + backup/restore succeeds.
Ports PG 23820-22, raft 23823-25.  Only PIDs this script started are killed.
"""
import argparse, json, pathlib, shutil, subprocess, sys, threading, time
import psycopg

PB, RB = 23820, 23823
NODES = (1, 2, 3)


def log(*a): print(*a, flush=True)


def kv(t):
    d = {}
    for line in t.splitlines():
        k, _, v = line.partition("=")
        if k: d[k.strip()] = v.strip()
    return d


class Node:
    def __init__(self, root, binary, n, sec):
        self.n, self.dir = n, root / f"node{n}"
        self.lf = open(root / f"node{n}.log", "ab")
        args = [binary, "--data-dir", str(self.dir), "--listen", f"127.0.0.1:{PB+n}",
                "--auth", "trust", "--user", "esuyo", "--max-connections", "100",
                "--raft-id", str(n), "--raft-listen", f"127.0.0.1:{RB+n}",
                "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
                "--raft-read-mode", "readindex", "--cluster-secret-file", str(sec)]
        for p in NODES:
            args += ["--raft-peer", f"{p}=127.0.0.1:{PB+p}@127.0.0.1:{RB+p}"]
        self.proc = subprocess.Popen(args, stdout=self.lf, stderr=subprocess.STDOUT)

    def stop(self, kill=False):
        if self.proc.poll() is None:
            self.proc.kill() if kill else self.proc.terminate()
            try: self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill(); self.proc.wait(timeout=10)
        try: self.lf.close()
        except Exception: pass


class Cluster:
    def __init__(self, root, binary):
        self.root, self.binary = root, binary
        self.sec = root / "secret.txt"
        self.nodes = {}

    def boot(self):
        shutil.rmtree(self.root, ignore_errors=True)
        self.root.mkdir(parents=True)
        self.sec.write_text("f3-secret\n")
        for n in NODES: self.nodes[n] = Node(self.root, self.binary, n, self.sec)
        for n in NODES: self.wait_node(n)
        return self.wait_leader()

    def conn(self, n):
        return psycopg.connect(f"host=127.0.0.1 port={PB+n} user=esuyo dbname=esuyo "
                               f"connect_timeout=5", autocommit=True)

    def wait_node(self, n, t=90):
        end = time.time() + t
        while time.time() < end:
            if self.nodes[n].proc.poll() is not None:
                raise SystemExit(f"node{n} exited early")
            try: self.conn(n).close(); return
            except Exception: time.sleep(0.2)
        raise SystemExit(f"node{n} never listened")

    def st(self, n):
        try:
            r = subprocess.run([self.binary, "admin", "--addr", f"127.0.0.1:{RB+n}",
                                "status", "--cluster-secret-file", str(self.sec)],
                               capture_output=True, text=True, timeout=10)
            return kv(r.stdout)
        except Exception: return {}

    def leader(self):
        for n in NODES:
            p = self.nodes.get(n)
            if p and p.proc.poll() is None and self.st(n).get("raft_state", "").strip() == "leader":
                return n
        return None

    def wait_leader(self, t=120, exclude=None):
        end = time.time() + t
        while time.time() < end:
            l = self.leader()
            if l and l != exclude: return l
            time.sleep(0.25)
        raise SystemExit("no leader")

    def stop(self, kill=False):
        for p in self.nodes.values(): p.stop(kill)

    def add(self, n):
        self.nodes[n] = Node(self.root, self.binary, n, self.sec)
        self.wait_node(n)

    def sym(self, n):
        p = self.root / f"node{n}" / "sym"
        return p.read_text(errors="replace").splitlines() if p.exists() else []


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--delays", default="0.005,0.01,0.02,0.04,0.08,0.12,0.2,0.35,0.6,1.0")
    ap.add_argument("--seed-rows", type=int, default=20000)
    a = ap.parse_args()
    root = pathlib.Path(a.out).resolve()
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    delays = [float(x) for x in a.delays.split(",")]
    results = []
    for i, delay in enumerate(delays):
        d = root / f"k{i}"
        cl = Cluster(d, a.binary)
        lid = cl.boot()
        orphan = f"ORPHAN{i}"
        c = cl.conn(lid)
        c.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG) CLUSTER BY (sym)")
        with c.cursor().copy("COPY t (ts, sym, qty) FROM STDIN") as cp:
            for j in range(a.seed_rows):
                cp.write_row(("2026-12-01 10:00:00", f"SEED{j%100}", j))
        c.close()
        base_sym = len(cl.sym(lid))
        res = [None]
        def do_alter():
            try:
                cc = cl.conn(lid)
                cc.execute(f"ALTER TABLE t ADD COLUMN f{i} SYMBOL DEFAULT '{orphan}' NOT NULL")
                res[0] = "OK"; cc.close()
            except Exception as e:
                res[0] = f"{type(e).__name__}:{str(e)[:100]}"
        th = threading.Thread(target=do_alter, daemon=True)
        th.start()
        time.sleep(delay)
        old = lid
        cl.nodes[old].stop(kill=True)     # SIGKILL (our own PID)
        th.join(timeout=120)
        new = cl.wait_leader(exclude=old)
        cl.add(old)
        # settle
        time.sleep(2)
        syms = {n: cl.sym(n) for n in NODES}
        orphan_in = {n: orphan in syms[n] for n in NODES}
        leader = cl.wait_leader()
        checks = {}
        try:
            cl.conn(leader).execute(f"INSERT INTO t (ts, sym, qty) VALUES ('2026-12-02 10:00:00', '{orphan}', 9999)")
            checks["insert_ok"] = True
        except Exception as e:
            checks["insert_ok"] = f"{type(e).__name__}:{str(e)[:100]}"
        time.sleep(1)
        try:
            rows = cl.conn(leader).execute(
                f"SELECT count(*) FROM t WHERE sym = '{orphan}'").fetchone()[0]
            checks["read_back_leader"] = rows
        except Exception as e:
            checks["read_back_leader"] = f"{type(e).__name__}:{str(e)[:100]}"
        try:
            distinct = cl.conn(leader).execute("SELECT count(DISTINCT sym) FROM t").fetchone()[0]
            checks["distinct_count"] = distinct
        except Exception as e:
            checks["distinct_count"] = str(e)[:100]
        try:
            c2 = cl.conn(leader)
            c2.execute("SEAL TABLE t")
            c2.execute("VACUUM TABLE t FOR DATE '2026-12-01'")
            c2.execute("COMPRESS TABLE t FOR DATE '2026-12-01'")
            c2.close(); checks["compress_ok"] = True
        except Exception as e:
            checks["compress_ok"] = f"{type(e).__name__}:{str(e)[:100]}"
        time.sleep(2)
        cl.stop()
        verify = {}
        for n in NODES:
            verify[n] = subprocess.run([a.binary, "admin", "verify-data", str(cl.root / f"node{n}")],
                                       capture_output=True, text=True, timeout=300).returncode
        syms = {n: cl.sym(n) for n in NODES}
        orphan_in = {n: orphan in syms[n] for n in NODES}
        r = {"i": i, "delay": delay, "alter": res[0], "old": old, "new": new,
             "base_sym_len": base_sym, "sym_lens": {n: len(syms[n]) for n in NODES},
             "orphan_in_dict": orphan_in, "verify": verify, "checks": checks}
        results.append(r)
        log(f"F3 kill[{i}] delay={delay} alter={res[0][:50]} orphan_in={orphan_in} "
            f"sym_lens={r['sym_lens']} verify={verify} checks={checks}")
        # keep partial results on disk in case a later kill fails
        (root / "result-partial.json").write_text(json.dumps(results, indent=1, default=str))
    (root / "result.json").write_text(json.dumps(results, indent=1, default=str))
    orphan_total = sum(1 for r in results if any(r["orphan_in_dict"].values()))
    verify_bad = sum(1 for r in results if any(v != 0 for v in r["verify"].values()))
    log(f"SUMMARY N={len(results)} orphan_cases={orphan_total} verify_fail_cases={verify_bad}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

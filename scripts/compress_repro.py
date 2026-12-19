#!/usr/bin/env python3
"""Deterministic-ish COMPRESS race reproduction (wedge3 round 2).

3-node Raft cluster; a background lane keeps INSERTing into `events`
while the main lane runs ROUNDS cycles of:
  CREATE wedge_c_<r> (clustered) -> INSERT old+new dates -> SEAL ->
  VACUUM older date -> COMPRESS older date -> SELECT -> DROP.
Pre-fix, COMPRESS captures its source LayoutDesc without settling
bg vacuum publishes; followers settle vacuums before applying
CompressPartition, so the CRC fence fails intermittently under load
and the cluster failed-stops.  Post-fix all rounds must pass.
Ends with applied_seq convergence, per-node table compare, node
stop, and `admin verify-data` rc check per data dir.
"""
import argparse
import json
import os
import pathlib
import subprocess
import sys
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg

NODE_IDS = (1, 2, 3)


def parse_status(text):
    kv = {}
    for line in text.splitlines():
        k, sep, v = line.partition("=")
        if sep:
            kv[k.strip()] = v.strip()
    return kv


class Repro:
    def __init__(self, args):
        self.args = args
        self.host = "127.0.0.1"
        self.root = pathlib.Path(os.path.abspath(args.out))
        self.root.mkdir(parents=True, exist_ok=True)
        self.sec = self.root / "secret.txt"
        self.sec.write_text("compress-repro-secret\n")
        self.dirs = {n: self.root / f"node{n}" for n in NODE_IDS}
        self.pg = {n: args.pg_base + n - 1 for n in NODE_IDS}
        self.raft = {n: args.pg_base + 3 + n - 1 for n in NODE_IDS}
        self.procs = {}
        self.stop = threading.Event()
        self.failed = []

    def start_node(self, nid):
        a = [self.args.binary, "--data-dir", str(self.dirs[nid]),
             "--listen", f"{self.host}:{self.pg[nid]}", "--auth", "trust",
             "--user", "esuyo", "--max-connections", "100",
             "--raft-id", str(nid), "--raft-listen", f"{self.host}:{self.raft[nid]}",
             "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
             "--raft-read-mode", "readindex", "--cluster-secret-file", str(self.sec)]
        for p in NODE_IDS:
            a += ["--raft-peer", f"{p}={self.host}:{self.pg[p]}@{self.host}:{self.raft[p]}"]
        proc = cu.spawn(a, self.root / f"node{nid}.log")
        self.procs[nid] = proc
        deadline = time.time() + 120
        while time.time() < deadline:
            if proc.poll() is not None:
                raise SystemExit(f"node{nid} exited {proc.returncode}")
            try:
                psycopg.connect(f"host={self.host} port={self.pg[nid]} user=esuyo dbname=esuyo connect_timeout=2", autocommit=True).close()
                return
            except Exception:
                time.sleep(0.2)
        raise SystemExit(f"node{nid} never listened")

    def status(self, nid):
        try:
            out = subprocess.run([self.args.binary, "admin", "--addr",
                                  f"{self.host}:{self.raft[nid]}", "status",
                                  "--cluster-secret-file", str(self.sec)],
                                 capture_output=True, text=True, timeout=10)
            return parse_status(out.stdout)
        except Exception as e:
            return {"_err": str(e)}

    def leader(self):
        for n in NODE_IDS:
            if self.status(n).get("raft_state") == "leader":
                return n
        return None

    def connect(self, nid=None, autocommit=True):
        nid = nid or self.leader()
        return psycopg.connect(f"host={self.host} port={self.pg[nid]} user=esuyo dbname=esuyo connect_timeout=5", autocommit=autocommit)

    def background_inserts(self):
        n = 0
        conn = None
        while not self.stop.is_set():
            n += 1
            try:
                if conn is None:
                    conn = self.connect()
                conn.execute("INSERT INTO events VALUES ('2026-12-05 10:00:00','AAPL',%s,%s)", (n % 500, n % 1000))
            except Exception as e:
                self.failed.append(f"bg insert: {e}")
                try:
                    if conn:
                        conn.close()
                except Exception:
                    pass
                conn = None
                time.sleep(0.5)
        try:
            if conn:
                conn.close()
        except Exception:
            pass

    def run(self):
        for n in NODE_IDS:
            self.start_node(n)
        deadline = time.time() + 120
        lid = None
        while time.time() < deadline and lid is None:
            lid = self.leader()
            time.sleep(0.25)
        if lid is None:
            raise SystemExit("no leader")
        print(f"leader={lid}", flush=True)
        with self.connect(lid) as c:
            c.execute("CREATE TABLE events (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
        bg = threading.Thread(target=self.background_inserts, daemon=True)
        bg.start()
        rounds_ok = 0
        try:
            with self.connect(lid) as c:
                cur = c.cursor()
                for r in range(self.args.rounds):
                    t = f"wedge_c_{r}"
                    try:
                        cur.execute(f"CREATE TABLE {t} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
                        # 2000 rows on the older date + delete half: the
                        # bg vacuum build/publish then takes long enough
                        # to still be in flight when COMPRESS captures.
                        vals = ",".join(
                            "('2026-11-14 10:%02d:%02d','AAPL',1.5,%d)" % ((i // 60) % 60, i % 60, i)
                            for i in range(2000))
                        cur.execute(f"INSERT INTO {t} VALUES {vals}")
                        cur.execute(f"INSERT INTO {t} VALUES ('2026-11-15 10:00:00','AAPL',3.5,999999)")
                        cur.execute(f"DELETE FROM {t} WHERE qty < 1000")
                        cur.execute(f"SEAL TABLE {t}")
                        cur.execute(f"VACUUM TABLE {t} FOR DATE '2026-11-14'")
                        cur.execute(f"COMPRESS TABLE {t} FOR DATE '2026-11-14'")
                        cnt = cur.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                        assert cnt == 1001, cnt
                        cur.execute(f"DROP TABLE {t}")
                        rounds_ok += 1
                        print(f"round {r} ok", flush=True)
                    except Exception as e:
                        print(f"round {r} FAILED: {e}", flush=True)
                        self.failed.append(f"round {r}: {e}")
                        break
                    # surface failed-stop early
                    for n in NODE_IDS:
                        st = self.status(n)
                        if "failed" in str(st.get("raft_state", "")):
                            self.failed.append(f"node{n} failed-stop at round {r}: {st}")
                            raise RuntimeError(f"node{n} failed-stop")
        finally:
            self.stop.set()
            bg.join(timeout=20)
        # convergence + compare + verify
        seqs = {}
        t0 = time.time()
        while time.time() - t0 < 120:
            seqs = {}
            for n in NODE_IDS:
                try:
                    seqs[n] = int(self.status(n).get("applied_seq") or 0)
                except Exception:
                    seqs[n] = -1
            if len(set(seqs.values())) == 1 and seqs[1] > 0:
                break
            time.sleep(2)
        print(f"applied_seq converged={len(set(seqs.values()))==1} seqs={seqs}", flush=True)
        per_node = {}
        for n in NODE_IDS:
            try:
                with self.connect(n) as c:
                    per_node[n] = c.execute("SELECT COUNT(*), COALESCE(SUM(qty),0) FROM events").fetchone()
            except Exception as e:
                per_node[n] = f"error: {e}"
        print(f"events per node: {per_node}", flush=True)
        identical = len({str(v) for v in per_node.values()}) == 1
        cu.terminate_all(self.procs)
        verify = {}
        for n in NODE_IDS:
            r = subprocess.run([self.args.binary, "admin", "verify-data", str(self.dirs[n])],
                               capture_output=True, text=True, timeout=300)
            verify[n] = r.returncode
        print(f"rounds_ok={rounds_ok}/{self.args.rounds} identical={identical} verify={verify} failures={self.failed[:5]}", flush=True)
        ok = rounds_ok == self.args.rounds and identical and all(v == 0 for v in verify.values()) and not self.failed
        print("RESULT " + ("PASS" if ok else "FAIL"), flush=True)
        return 0 if ok else 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--rounds", type=int, default=20)
    ap.add_argument("--pg-base", type=int, default=22171)
    args = ap.parse_args()
    r = Repro(args)
    try:
        return r.run()
    finally:
        try:
            cu.terminate_all(r.procs)
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())

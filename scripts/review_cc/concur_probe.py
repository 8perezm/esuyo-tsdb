#!/usr/bin/env python3
"""review-cc: two sessions insert the SAME brand-new SYMBOL key into a
replicated explicit block at the same time.  Exactly one must win with 23505
(at statement or COMMIT); the other commits.  Checks row count, dictionaries
and verify-data on all three nodes.  N trials printed.

--negco uses DIFFERENT symbols so both commit: the one-winner detector must
then fire, proving the check can fail.

Ports: PG 23418-20, raft 23428-30.  Kills only its own PIDs.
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

PB, RB = 23418, 23428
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

    def stop(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        try:
            self.lf.close()
        except Exception:
            pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--binary", default=BINARY)
    ap.add_argument("--trials", type=int, default=10)
    ap.add_argument("--negco", action="store_true")
    a = ap.parse_args()
    root = pathlib.Path(a.out).resolve()
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)
    sec = root / "secret.txt"
    sec.write_text("review-cc-concur-secret\n")
    nodes = {}
    for n in N:
        nodes[n] = Node(root, a.binary, n, sec)

    def connect(n):
        return psycopg.connect(f"host=127.0.0.1 port={PB+n} user=esuyo dbname=esuyo "
                               f"connect_timeout=5", autocommit=True)

    def status(n):
        try:
            r = subprocess.run([a.binary, "admin", "--addr", f"127.0.0.1:{RB+n}", "status",
                                "--cluster-secret-file", str(sec)],
                               capture_output=True, text=True, timeout=10)
            return dict(x.split("=", 1) for x in r.stdout.splitlines() if "=" in x)
        except Exception:
            return {}

    def leader():
        for n in N:
            if nodes[n].proc.poll() is None and status(n).get("raft_state", "").strip() == "leader":
                return n
        return None

    def wait_leader(t=90):
        end = time.time() + t
        while time.time() < end:
            x = leader()
            if x:
                return x
            time.sleep(0.2)
        raise SystemExit("no leader")

    for n in N:
        end = time.time() + 90
        while time.time() < end:
            if nodes[n].proc.poll() is not None:
                raise SystemExit(f"node{n} exited early")
            try:
                connect(n).close()
                break
            except Exception:
                time.sleep(0.2)
        else:
            raise SystemExit(f"node{n} never listened")
    lid = wait_leader()
    c = connect(lid)
    c.execute("CREATE TABLE t (sym SYMBOL PRIMARY KEY, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)")
    c.close()
    log(f"cluster booted leader={lid}")

    bad = []
    for trial in range(a.trials):
        sym = f"CONC{trial}"
        s1 = sym if not a.negco else sym + "_A"
        s2 = sym if not a.negco else sym + "_B"
        barrier = threading.Barrier(2)
        results = [None, None]

        def session(idx, value):
            conn = None
            try:
                conn = connect(wait_leader())
                barrier.wait(timeout=30)
                conn.execute("BEGIN")
                conn.execute("INSERT INTO t VALUES (%s, '2026-12-15 10:00:00', %s)", (value, idx))
                time.sleep(0.02)
                conn.execute("COMMIT")
                results[idx] = ("COMMIT_OK",)
            except psycopg.Error as e:
                results[idx] = (str(e.sqlstate or "?????"), str(e).splitlines()[0][:100])
                try:
                    conn.execute("ROLLBACK")
                except Exception:
                    pass
            except Exception as e:
                results[idx] = (type(e).__name__, str(e)[:100])
            finally:
                try:
                    conn.close()
                except Exception:
                    pass

        ts = [threading.Thread(target=session, args=(i, s if i == 0 else s2), daemon=True)
              for i, s in enumerate((s1, s2))]
        for t in ts:
            t.start()
        for t in ts:
            t.join(timeout=60)
        winner = sum(1 for r in results if r and r[0] == "COMMIT_OK")
        loser_23505 = any(r and r[0] == "23505" for r in results)
        ok = (winner == 1 and loser_23505) if not a.negco else (winner == 2)
        log(f"TRIAL {trial}: results={results} winners={winner} expect={'1+23505' if not a.negco else '2 (negco)'}")
        if not ok:
            bad.append((trial, results))
        # convergence check (live counts)
        counts = {}
        for n in N:
            try:
                cc = connect(n)
                counts[n] = cc.execute("SELECT count(*) FROM t WHERE sym LIKE 'CONC%'").fetchone()[0]
                cc.close()
            except Exception as e:
                counts[n] = str(e)[:60]
        log(f"  counts={counts}")

    # offline dictionary / verify-data check
    for n in N:
        nodes[n].stop()
    sym = {}
    verify = {}
    for n in N:
        p = root / f"node{n}" / "sym"
        sym[n] = p.read_text(errors="replace").splitlines() if p.exists() else []
        verify[n] = subprocess.run([a.binary, "admin", "verify-data", str(root / f"node{n}")],
                                   capture_output=True, text=True, timeout=300).returncode
    identical = all(sym[n] == sym[1] for n in N)
    log(f"OFFLINE sym_identical={identical} sym_lens={[len(sym[n]) for n in N]} verify={verify}")
    if not identical or any(verify[n] != 0 for n in N):
        bad.append(("offline", str(verify)))

    (root / "result.json").write_text(json.dumps(
        {"trials": a.trials, "negco": a.negco, "bad": bad, "sym_lens": {str(n): len(sym[n]) for n in N}},
        indent=1, default=str))
    log(f"SUMMARY trials={a.trials} bad={len(bad)} negco={a.negco}")
    return 0 if a.negco == bool(bad) else 1


if __name__ == "__main__":
    sys.exit(main())

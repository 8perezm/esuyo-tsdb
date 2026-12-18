#!/usr/bin/env python3
"""review-cc: can a detached arena id be resolved against the LIVE dictionary
and yield a WRONG symbol string (false 23505)?

Interleaving on a 3-node Raft leader, compared with PG 18.7:
  seed committed row sym='BASE' (live id 0)
  A: BEGIN; UPDATE committed row sym -> 'ARENA_X'  (arena id = base_len = 1)
  B: autocommit INSERT sym='LIVE_X'               (live id 1)
  A: INSERT sym='LIVE_X'                          (PG: OK; ES: false 23505?)
  A: COMMIT
N = trials (different symbol / live-id offsets).  Ports PG 23431-33, raft 23434-36.
"""
import argparse
import json
import pathlib
import shutil
import subprocess
import sys
import time

import psycopg

PB, RB = 23431, 23434
N = (1, 2, 3)
BINARY = "/dev/shm/review-cc-target/debug/esuyo-server"
PG_ORACLE = "host=127.0.0.1 port=23400 user=agent dbname=postgres connect_timeout=5"


def log(*a):
    print(*a, flush=True)


def outcome(fn):
    try:
        return ("OK", fn())
    except psycopg.Error as e:
        return (str(e.sqlstate or "?????"), str(e).splitlines()[0][:120])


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
    ap.add_argument("--trials", type=int, default=6)
    ap.add_argument("--skip-b", action="store_true",
                    help="negative control: no concurrent live interning")
    a = ap.parse_args()
    root = pathlib.Path(a.out).resolve()
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)
    sec = root / "secret.txt"
    sec.write_text("review-cc-wrongdict-secret\n")
    nodes = {n: Node(root, a.binary, n, sec) for n in N}

    def conn(n):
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
            try:
                conn(n).close()
                break
            except Exception:
                time.sleep(0.2)
        else:
            raise SystemExit(f"node{n} never listened")
    lid = wait_leader()
    log(f"cluster leader={lid}")
    pg = psycopg.connect(PG_ORACLE, autocommit=True)

    bad = []
    for trial in range(a.trials):
        tbl = f"wd{trial}"
        arena = f"ARENA_X_{trial}"
        live = f"LIVE_X_{trial}"
        ddl_e = [f"CREATE TABLE {tbl} (id LONG PRIMARY KEY, sym SYMBOL, ts TIMESTAMP)",
                 f"CREATE UNIQUE INDEX {tbl}_sym_uq ON {tbl} (sym)"]
        ddl_p = [f"CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, sym TEXT, ts TIMESTAMP)",
                 f"CREATE UNIQUE INDEX {tbl}_sym_uq ON {tbl} (sym)"]
        e = conn(lid)
        for c, seq in ((e, ddl_e), (pg, ddl_p)):
            outcome(lambda: c.execute("DROP TABLE IF EXISTS " + tbl))
            for ddl in seq:
                r = outcome(lambda: c.execute(ddl))
                if r[0] != "OK":
                    log(f"DDL FAIL {r}")
        outcome(lambda: e.execute(f"INSERT INTO {tbl} VALUES (1, 'BASE', '2026-12-01 10:00:00')"))
        outcome(lambda: pg.execute(f"INSERT INTO {tbl} VALUES (1, 'BASE', '2026-12-01 10:00:00')"))

        trace = []
        e.execute("BEGIN")
        pg.execute("BEGIN")
        trace.append(("A-update", *outcome(lambda: e.execute(
            f"UPDATE {tbl} SET sym=%s WHERE id=1", (arena,)))[:1],
            outcome(lambda: pg.execute(f"UPDATE {tbl} SET sym=%s WHERE id=1", (arena,)))[:1]))
        # B: a concurrent autocommit writer takes the next LIVE dictionary id
        rb = ("SKIPPED",)
        if not a.skip_b:
            b = conn(lid)
            rb = outcome(lambda: b.execute(
                f"INSERT INTO {tbl} VALUES (2, %s, '2026-12-01 10:00:00')", (live,)))
            b.close()
        trace.append(("B-autocommit", rb[0], "OK"))
        r_e = outcome(lambda: e.execute(
            f"INSERT INTO {tbl} VALUES (3, %s, '2026-12-01 10:00:00')", (live,)))[0]
        r_p = outcome(lambda: pg.execute(
            f"INSERT INTO {tbl} VALUES (3, %s, '2026-12-01 10:00:00')", (live,)))[0]
        trace.append(("A-insert-live", r_e, r_p))
        c_e = outcome(lambda: e.execute("COMMIT"))[0]
        c_p = outcome(lambda: pg.execute("COMMIT"))[0]
        trace.append(("A-commit", c_e, c_p))
        if r_e != r_p:
            bad.append((trial, "insert", r_e, r_p))
        log(f"TRIAL {trial}: " + ", ".join(f"{l}:ES={x}/PG={y}" for l, x, y in trace))
        e.close()

    for n in N:
        nodes[n].stop()
    sym = {}
    verify = {}
    for n in N:
        p = root / f"node{n}" / "sym"
        sym[n] = p.read_text(errors="replace").splitlines() if p.exists() else []
        verify[n] = subprocess.run([a.binary, "admin", "verify-data", str(root / f"node{n}")],
                                   capture_output=True, text=True, timeout=300).returncode
    log(f"OFFLINE sym_identical={all(sym[n]==sym[1] for n in N)} "
        f"verify={verify} sym_lens={[len(sym[n]) for n in N]}")
    (root / "result.json").write_text(json.dumps(
        {"trials": a.trials, "bad": bad, "sym_lens": {str(n): len(sym[n]) for n in N}}, indent=1))
    log(f"SUMMARY trials={a.trials} bad={len(bad)}")
    pg.close()
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())

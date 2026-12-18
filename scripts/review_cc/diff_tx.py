#!/usr/bin/env python3
"""review-cc: explicit-tx SYMBOL key semantics vs PG 18.7 + 3-node Raft convergence.

Compares SQLSTATE at each statement (not messages) and final table contents between
PostgreSQL 18.7 (loopback 23400, --locale=C) and a 3-node esuyo Raft cluster
(23411-13 PG, 23421-23 raft).  Prints N (scenarios / seeds / statements).
Node dictionaries + verify-data are collected only after a clean shutdown (the
live `sym` file is flushed on exit).  --negco injects a deliberate wrong
SQLSTATE into the comparator so the check is demonstrably able to fail.
Ports only in 23400-23449; every server is killed by its own PID.
"""
import argparse
import json
import pathlib
import random
import shutil
import subprocess
import sys
import time

import psycopg

PB = 23410          # esuyo PG ports PB+1..PB+3
RB = 23420          # esuyo raft ports RB+1..RB+3
PG_ORACLE = "host=127.0.0.1 port=23400 user=agent dbname=postgres connect_timeout=5"
BINARY = "/dev/shm/review-cc-target/debug/esuyo-server"
NODES = (1, 2, 3)
TS = "'2026-12-01 10:00:00'"


def log(*a):
    print(*a, flush=True)


def outcome(fn):
    try:
        return ("OK", fn())
    except psycopg.Error as e:
        return (str(e.sqlstate or "?????"), str(e).splitlines()[0][:160])


class Node:
    def __init__(self, root, binary, n, secret):
        self.n = n
        self.dir = root / f"node{n}"
        self.logf = open(root / f"node{n}.log", "ab")
        args = [binary, "--data-dir", str(self.dir), "--listen", f"127.0.0.1:{PB+n}",
                "--auth", "trust", "--user", "esuyo", "--max-connections", "100",
                "--raft-id", str(n), "--raft-listen", f"127.0.0.1:{RB+n}",
                "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
                "--raft-read-mode", "readindex", "--cluster-secret-file", str(secret)]
        for p in NODES:
            args += ["--raft-peer", f"{p}=127.0.0.1:{PB+p}@127.0.0.1:{RB+p}"]
        self.proc = subprocess.Popen(args, stdout=self.logf, stderr=subprocess.STDOUT)

    def stop(self, kill=False):
        if self.proc.poll() is None:
            self.proc.kill() if kill else self.proc.terminate()
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        try:
            self.logf.close()
        except Exception:
            pass


class Cluster:
    def __init__(self, root, binary):
        self.root = root
        self.binary = binary
        self.nodes = {}
        self.secret = root / "secret.txt"

    def start(self, fresh=True):
        if fresh and self.root.exists():
            shutil.rmtree(self.root)
        self.root.mkdir(parents=True, exist_ok=True)
        if not self.secret.exists():
            self.secret.write_text("review-cc-secret\n")
        for n in NODES:
            self.nodes[n] = Node(self.root, self.binary, n, self.secret)
        for n in NODES:
            self.wait_node(n, 90)

    def wait_node(self, n, timeout):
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
            return dict(line.split("=", 1) for line in r.stdout.splitlines() if "=" in line)
        except Exception as e:
            return {"_err": str(e)}

    def leader(self):
        for n in NODES:
            p = self.nodes.get(n)
            if p and p.proc.poll() is None and self.status(n).get("raft_state", "").strip() == "leader":
                return n
        return None

    def wait_leader(self, timeout=90):
        end = time.time() + timeout
        while time.time() < end:
            n = self.leader()
            if n:
                return n
            time.sleep(0.25)
        raise SystemExit("no leader")

    def stop(self, kill=False):
        for n in self.nodes.values():
            n.stop(kill)

    def restart(self):
        self.stop()
        for n in NODES:
            self.nodes[n] = Node(self.root, self.binary, n, self.secret)
        for n in NODES:
            self.wait_node(n, 90)
        return self.wait_leader()

    def collect_offline(self):
        """Call after all nodes are stopped: `sym` is flushed on clean exit."""
        d = {"sym": {}, "verify": {}}
        for n in NODES:
            p = self.root / f"node{n}" / "sym"
            d["sym"][n] = p.read_text(errors="replace").splitlines() if p.exists() else []
            d["verify"][n] = subprocess.run(
                [self.binary, "admin", "verify-data", str(self.root / f"node{n}")],
                capture_output=True, text=True, timeout=300).returncode
        return d


def dict_identical(d):
    base = d["sym"][1]
    return all(d["sym"][n] == base for n in NODES)


def mk_pk(tbl):
    return ([f"CREATE TABLE {tbl} (sym SYMBOL PRIMARY KEY, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)"],
            [f"CREATE TABLE {tbl} (sym TEXT PRIMARY KEY, ts TIMESTAMP, qty BIGINT)"])


def mk_unique(tbl):
    # PK on a non-symbol id + a UNIQUE INDEX on the SYMBOL column: esuyo
    # refuses inline table UNIQUE but supports CREATE UNIQUE INDEX, and
    # allows a unique-index key to be UPDATEd (PK-column UPDATE is refused).
    return ([f"CREATE TABLE {tbl} (id LONG PRIMARY KEY, sym SYMBOL, ts TIMESTAMP)",
             f"CREATE UNIQUE INDEX {tbl}_sym_uq ON {tbl} (sym)"],
            [f"CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, sym TEXT, ts TIMESTAMP)",
             f"CREATE UNIQUE INDEX {tbl}_sym_uq ON {tbl} (sym)"])


class Diff:
    def __init__(self, pgconn, cluster, negco):
        self.pg = pgconn
        self.cl = cluster
        self.negco = negco
        self.statements = 0
        self.mismatches = []

    def run(self, name, ddls, steps):
        ddl_es, ddl_ps = ddls
        tbl = ddl_es[0].split()[2]
        lead = self.cl.wait_leader()
        e = self.cl.connect(lead)
        p = self.pg
        ddl_results = []
        for conn, seq in ((e, ddl_es), (p, ddl_ps)):
            ddl_results.append(outcome(lambda: conn.execute("DROP TABLE IF EXISTS " + tbl)))
            for ddl in seq:
                ddl_results.append(outcome(lambda: conn.execute(ddl)))
        if any(r[0] != "OK" for r in ddl_results):
            self.mismatches.append((name, "DDL", str(ddl_results), ""))
            log(f"SCENARIO {name}: DDL FAILED {ddl_results}")
            e.close()
            return [], False
        trace = []
        for label, sql, params in steps:
            r_e = outcome(lambda: e.execute(sql, params) if params else e.execute(sql))
            r_p = outcome(lambda: p.execute(sql, params) if params else p.execute(sql))
            self.statements += 2
            recorded_e = r_e
            if self.negco and label == "second":
                recorded_e = ("99999", "injected")
            ok = recorded_e[0] == r_p[0]
            trace.append((label, r_p[0], recorded_e[0], ok))
            if label.startswith("sel"):
                log(f"    {label} rows PG={r_p[1]} ES={r_e[1]}")
            if not ok:
                self.mismatches.append((name, label, r_p[0], recorded_e[0]))
        # Clean up any aborted/failed block so the final read reflects
        # only what actually committed on each engine.
        outcome(lambda: e.execute("ROLLBACK"))
        outcome(lambda: p.execute("ROLLBACK"))
        sel = f"SELECT * FROM {tbl} ORDER BY 1"
        f_e = outcome(lambda: e.execute(sel).fetchall())
        f_p = outcome(lambda: p.execute(sel).fetchall())
        content_ok = f_e[1] == f_p[1]
        if not content_ok:
            self.mismatches.append((name, "final-contents", str(f_p[1])[:100], str(f_e[1])[:100]))
        log(f"SCENARIO {name}: " + ", ".join(f"{l}:PG={ps}/ES={es}" for l, ps, es, _ in trace) +
            f" content={'OK' if content_ok else 'DIFF'}")
        e.close()
        return trace, content_ok


def scenarios():
    out = []
    out.append(("dup-new-symbol-PK", mk_pk("t_dupnew"), [
        ("begin", "BEGIN", ()),
        ("first", "INSERT INTO t_dupnew VALUES (%s, " + TS + ", 1)", ("BRANDNEW_A",)),
        ("second", "INSERT INTO t_dupnew VALUES (%s, " + TS + ", 2)", ("BRANDNEW_A",)),
        ("commit", "COMMIT", ()),
    ]))
    out.append(("new-symbol-exists-committed", mk_pk("t_compext"), [
        ("seed", "INSERT INTO t_compext VALUES (%s, " + TS + ", 0)", ("COMPEXIST",)),
        ("begin", "BEGIN", ()),
        ("dup", "INSERT INTO t_compext VALUES (%s, " + TS + ", 1)", ("COMPEXIST",)),
        ("commit", "COMMIT", ()),
    ]))
    out.append(("insert-update-key-then-insert", mk_unique("t_updkey"), [
        ("seed1", "INSERT INTO t_updkey VALUES (1, %s, " + TS + ")", ("OLDKEY",)),
        ("seed2", "INSERT INTO t_updkey VALUES (2, %s, " + TS + ")", (" OTHER",)),
        ("begin", "BEGIN", ()),
        ("update", "UPDATE t_updkey SET sym=%s WHERE id=1", ("UNIQNEW_W",)),
        ("insert", "INSERT INTO t_updkey VALUES (3, %s, " + TS + ")", ("UNIQNEW_W",)),
        ("sel-after-insert", "SELECT id, sym FROM t_updkey ORDER BY id", ()),
        ("commit", "COMMIT", ()),
    ]))
    out.append(("savepoint-rollback-reinsert", mk_pk("t_savepoint"), [
        ("begin", "BEGIN", ()),
        ("first", "INSERT INTO t_savepoint VALUES (%s, " + TS + ", 1)", ("SPNEW",)),
        ("savepoint", "SAVEPOINT sp", ()),
        ("second", "INSERT INTO t_savepoint VALUES (%s, " + TS + ", 2)", ("SPNEW2",)),
        ("rollback_to", "ROLLBACK TO SAVEPOINT sp", ()),
        ("reinsert", "INSERT INTO t_savepoint VALUES (%s, " + TS + ", 3)", ("SPNEW2",)),
        ("commit", "COMMIT", ()),
    ]))
    out.append(("unique-symbol-dup-new", mk_unique("t_uniq"), [
        ("begin", "BEGIN", ()),
        ("first", "INSERT INTO t_uniq VALUES (1, %s, " + TS + ")", ("UNQNEW",)),
        ("second", "INSERT INTO t_uniq VALUES (2, %s, " + TS + ")", ("UNQNEW",)),
        ("commit", "COMMIT", ()),
    ]))
    out.append(("composite-pk-symbol", (
        ["CREATE TABLE t_comppk (sym SYMBOL, ts TIMESTAMP, qty LONG, PRIMARY KEY (sym, ts)) CLUSTER BY (sym)"],
        ["CREATE TABLE t_comppk (sym TEXT, ts TIMESTAMP, qty BIGINT, PRIMARY KEY (sym, ts))"]), [
        ("begin", "BEGIN", ()),
        ("first", "INSERT INTO t_comppk VALUES (%s, " + TS + ", 1)", ("CPNEW",)),
        ("second", "INSERT INTO t_comppk VALUES (%s, " + TS + ", 2)", ("CPNEW",)),
        ("third", "INSERT INTO t_comppk VALUES (%s, '2026-12-02 10:00:00', 3)", ("CPNEW",)),
        ("commit", "COMMIT", ()),
    ]))
    out.append(("on-conflict-new-symbols", (
        ["CREATE TABLE t_oc (id LONG PRIMARY KEY, sym SYMBOL, ts TIMESTAMP)"],
        ["CREATE TABLE t_oc (id BIGINT PRIMARY KEY, sym TEXT, ts TIMESTAMP)"]), [
        ("begin", "BEGIN", ()),
        ("ins1", "INSERT INTO t_oc VALUES (1, %s, " + TS + ") ON CONFLICT (id) DO NOTHING", ("OCNEW1",)),
        ("ins2", "INSERT INTO t_oc VALUES (1, %s, " + TS + ") ON CONFLICT (id) DO NOTHING", ("OCNEW2",)),
        ("ins3", "INSERT INTO t_oc VALUES (2, %s, " + TS + ") ON CONFLICT (id) DO UPDATE SET sym=EXCLUDED.sym", ("OCNEW3",)),
        ("commit", "COMMIT", ()),
    ]))
    return out


def random_script(seed, tbl):
    rnd = random.Random(seed)
    syms = [f"R{seed}_{i}" for i in range(8)]
    steps = [("begin", "BEGIN", ())]
    for i in range(rnd.randint(8, 14)):
        op = rnd.choice(["ins", "ins", "dup", "upd", "sp", "rb", "ins"])
        s = rnd.choice(syms)
        if op in ("ins", "dup"):
            steps.append((f"{op}{i}", f"INSERT INTO {tbl} VALUES ({rnd.randint(1,9999)}, %s, {TS})", (s,)))
        elif op == "upd":
            steps.append((f"u{i}", f"UPDATE {tbl} SET sym=%s WHERE id={rnd.randint(1,3)}", (f"{s}U",)))
        elif op == "sp":
            steps.append((f"s{i}", "SAVEPOINT sp", ()))
        elif op == "rb":
            steps.append((f"r{i}", "ROLLBACK TO SAVEPOINT sp", ()))
    steps.append(("commit", "COMMIT", ()))
    return steps


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--binary", default=BINARY)
    ap.add_argument("--seeds", type=int, default=40)
    ap.add_argument("--negco", action="store_true")
    a = ap.parse_args()
    root = pathlib.Path(a.out).resolve()
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)

    cl = Cluster(root / "cluster", a.binary)
    cl.start()
    lid = cl.wait_leader()
    log(f"cluster started, leader={lid}")
    pg = psycopg.connect(PG_ORACLE, autocommit=True)
    log("PG oracle:", pg.execute("select version()").fetchone()[0][:60])

    diff = Diff(pg, cl, a.negco)
    for name, ddls, steps in scenarios():
        diff.run(name, ddls, steps)

    diverged = 0
    for seed in range(a.seeds):
        tbl = f"r{seed}"
        steps = random_script(seed, tbl)
        _, ok = diff.run(f"seed={seed}", mk_unique(tbl), steps)
        if not ok:
            diverged += 1
    log(f"RANDOM seeds={a.seeds} diverged={diverged}")

    # COPY in a transaction with duplicate new symbols (unique symbol column)
    for eng, tbl, ddls in (("raft", "cp_e", mk_unique("cp_e")),
                           ("pg", "cp_p", mk_unique("cp_p"))):
        conn = cl.connect(cl.wait_leader()) if eng == "raft" else psycopg.connect(PG_ORACLE, autocommit=True)
        outcome(lambda: conn.execute("DROP TABLE IF EXISTS " + tbl))
        for ddl in (ddls[0] if eng == "raft" else ddls[1]):
            r = outcome(lambda: conn.execute(ddl))
            log(f"COPY DDL {tbl}: {r[0]}")
        conn.close()
    for eng in ("raft", "pg"):
        tbl = "cp_e" if eng == "raft" else "cp_p"
        conn = cl.connect(cl.wait_leader()) if eng == "raft" else psycopg.connect(PG_ORACLE, autocommit=True)
        try:
            conn.execute("BEGIN")
            with conn.cursor().copy(f"COPY {tbl} (id, sym, ts) FROM STDIN") as cp:
                cp.write_row((1, "COPYNEW", TS))
                cp.write_row((2, "COPYNEW", TS))
            conn.execute("COMMIT")
            res = "OK"
        except psycopg.Error as exc:
            res = f"{exc.sqlstate}: {str(exc).splitlines()[0][:120]}"
            outcome(lambda: conn.execute("ROLLBACK"))
        log(f"COPY-in-tx {eng}: {res}")
        conn.close()

    # Offline convergence check, then restart and check again
    cl.stop()
    c1 = cl.collect_offline()
    log(f"OFFLINE sym_identical={dict_identical(c1)} sym_lens={[len(c1['sym'][n]) for n in NODES]} "
        f"verify={c1['verify']}")
    if not dict_identical(c1) or any(c1["verify"][n] != 0 for n in NODES):
        diff.mismatches.append(("offline", "nodes", "", "diverged"))
    lid = cl.restart()
    rd = diff.run("post-restart-dup", mk_pk("t_restart"), [
        ("begin", "BEGIN", ()),
        ("first", "INSERT INTO t_restart VALUES (%s, " + TS + ", 1)", ("RESTNEW",)),
        ("second", "INSERT INTO t_restart VALUES (%s, " + TS + ", 2)", ("RESTNEW",)),
        ("commit", "COMMIT", ()),
    ])
    cl.stop()
    c2 = cl.collect_offline()
    log(f"AFTER RESTART leader={lid} sym_identical={dict_identical(c2)} "
        f"sym_lens={[len(c2['sym'][n]) for n in NODES]} verify={c2['verify']}")
    if not dict_identical(c2) or any(c2["verify"][n] != 0 for n in NODES):
        diff.mismatches.append(("restart", "nodes", "", "diverged"))

    summary = {"statements_compared": diff.statements, "mismatches": diff.mismatches,
               "random_seeds": a.seeds, "negco": a.negco, "offline": c1, "after_restart": c2}
    (root / "result.json").write_text(json.dumps(summary, indent=1, default=str))
    log(f"SUMMARY statements={diff.statements} mismatches={len(diff.mismatches)} negco={a.negco}")
    for m in diff.mismatches[:60]:
        log("  MISMATCH", m)
    pg.close()
    return 0 if a.negco == bool(diff.mismatches) else 1


if __name__ == "__main__":
    sys.exit(main())

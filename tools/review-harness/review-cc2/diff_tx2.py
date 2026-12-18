#!/usr/bin/env python3
"""review-cc2 independent differential: COMPRESS x constraints x explicit-tx.

Compares SQLSTATE (error class) of EVERY statement, plus final contents,
between PostgreSQL 18.7 (port 23800, --locale=C) and a 3-node esuyo Raft
cluster (PG 23801-03, raft 23811-13).  Fresh seed range (5000+), N>=600.

Sessions: steps carry an actor id ('a' or 'b'); each engine gets two
independent connections so post-BEGIN committed rows from the other session
can be exercised.  --negco injects one deliberate wrong SQLSTATE so the
comparator is demonstrably able to fail.  Prints N (statements, seeds).

Usage: diff_tx2.py --binary B --out D [--seeds 60] [--negco]
"""
import argparse, json, pathlib, random, shutil, subprocess, sys, time
import psycopg

PB, RB, PG_ORACLE = 23800, 23810, 23800
NODES = (1, 2, 3)
TS = "'2026-12-01 10:00:00'"
BINARY = "/dev/shm/review-cc2-target/debug/esuyo-server"


def log(*a):
    print(*a, flush=True)


def outcome(fn):
    try:
        return ("OK", fn())
    except psycopg.Error as e:
        return (str(e.sqlstate or "?????"), str(e).splitlines()[0][:150])


def norm(v):
    if isinstance(v, bytes):
        return v.decode("utf-8", "replace")
    if isinstance(v, (list, tuple)):
        return tuple(norm(x) for x in v)
    return v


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
                self.proc.kill(); self.proc.wait(timeout=10)
        try:
            self.logf.close()
        except Exception:
            pass


class Cluster:
    def __init__(self, root, binary):
        self.root, self.binary = root, binary
        self.nodes, self.secret = {}, root / "secret.txt"

    def start(self):
        shutil.rmtree(self.root, ignore_errors=True)
        self.root.mkdir(parents=True, exist_ok=True)
        self.secret.write_text("review-cc2-secret\n")
        for n in NODES:
            self.nodes[n] = Node(self.root, self.binary, n, self.secret)
        for n in NODES:
            self.wait_node(n, 90)

    def wait_node(self, n, t):
        end = time.time() + t
        while time.time() < end:
            if self.nodes[n].proc.poll() is not None:
                raise SystemExit(f"node{n} exited early")
            try:
                self.connect(n).close(); return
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

    def wait_leader(self, t=90):
        end = time.time() + t
        while time.time() < end:
            l = self.leader()
            if l: return l
            time.sleep(0.25)
        raise SystemExit("no leader")

    def stop(self):
        for n in self.nodes.values(): n.stop()

    def restart(self):
        self.stop()
        for n in NODES: self.nodes[n] = Node(self.root, self.binary, n, self.secret)
        for n in NODES: self.wait_node(n, 90)
        return self.wait_leader()

    def collect_offline(self):
        d = {"sym": {}, "verify": {}}
        for n in NODES:
            p = self.root / f"node{n}" / "sym"
            d["sym"][n] = p.read_text(errors="replace").splitlines() if p.exists() else []
            d["verify"][n] = subprocess.run([self.binary, "admin", "verify-data",
                                             str(self.root / f"node{n}")],
                                            capture_output=True, text=True, timeout=300).returncode
        return d


def diff_identical(d):
    b = d["sym"][1]
    return all(d["sym"][n] == b for n in NODES)


def pk(t):
    return ([f"CREATE TABLE {t} (sym SYMBOL PRIMARY KEY, ts TIMESTAMP, qty LONG) CLUSTER BY (sym)"],
            [f"CREATE TABLE {t} (sym TEXT PRIMARY KEY, ts TIMESTAMP, qty BIGINT)"])


def uq(t):
    return ([f"CREATE TABLE {t} (id LONG PRIMARY KEY, sym SYMBOL, ts TIMESTAMP)",
             f"CREATE UNIQUE INDEX {t}_sym_uq ON {t} (sym)",
             f"CREATE TABLE {t}_other (sym SYMBOL, ts TIMESTAMP)"],
            [f"CREATE TABLE {t} (id BIGINT PRIMARY KEY, sym TEXT, ts TIMESTAMP)",
             f"CREATE UNIQUE INDEX {t}_sym_uq ON {t} (sym)",
             f"CREATE TABLE {t}_other (sym TEXT, ts TIMESTAMP)"])


SCENARIOS = []


def add(name, ddls, steps):
    SCENARIOS.append((name, ddls, steps))


# F1 shape: live id assigned after BEGIN collides with a detached arena id
add("f1-live-id-collides-arena", uq("t_f1"), [
    ("a", "seed", "INSERT INTO t_f1 VALUES (1, %s, " + TS + ")", ("BASE",)),
    ("a", "begin", "BEGIN", ()),
    ("a", "arena-upd", "UPDATE t_f1 SET sym=%s WHERE id=1", ("ARENA_X",)),
    ("b", "live-ins", "INSERT INTO t_f1_other VALUES (%s, " + TS + ")", ("LIVE_X",)),
    ("a", "a-ins-live", "INSERT INTO t_f1 VALUES (2, %s, " + TS + ")", ("LIVE_X",)),
    ("a", "a-sel", "SELECT id, sym FROM t_f1 ORDER BY id", ()),
    ("a", "commit", "COMMIT", ()),
])
# same symbol text interned both live (session B, in another table) and in
# the arena (session A); A then inserts another row with that same text.
add("same-text-live-and-arena", uq("t_same"), [
    ("a", "begin", "BEGIN", ()),
    ("a", "arena-ins", "INSERT INTO t_same VALUES (1, %s, " + TS + ")", ("SHARED",)),
    ("b", "live-ins", "INSERT INTO t_same_other VALUES (%s, " + TS + ")", ("SHARED",)),
    ("a", "a-ins-again", "INSERT INTO t_same VALUES (2, %s, " + TS + ")", ("SHARED",)),
    ("a", "a-sel", "SELECT id, sym FROM t_same ORDER BY id", ()),
    ("a", "commit", "COMMIT", ()),
])
# F2 shape: duplicate of an in-block arena UPDATE key rejected at INSERT
add("f2-arena-update-dup", uq("t_f2"), [
    ("a", "seed1", "INSERT INTO t_f2 VALUES (1, %s, " + TS + ")", ("OLDKEY",)),
    ("a", "seed2", "INSERT INTO t_f2 VALUES (2, %s, " + TS + ")", (" OTHER",)),
    ("a", "begin", "BEGIN", ()),
    ("a", "upd", "UPDATE t_f2 SET sym=%s WHERE id=1", ("UNIQNEW_W",)),
    ("a", "ins-dup", "INSERT INTO t_f2 VALUES (3, %s, " + TS + ")", ("UNIQNEW_W",)),
    ("a", "sel-after", "SELECT id, sym FROM t_f2 ORDER BY id", ()),
    ("a", "commit", "COMMIT", ()),
])
add("symbols-created-in-tx-used-later", pk("t_created"), [
    ("a", "begin", "BEGIN", ()),
    ("a", "ins", "INSERT INTO t_created VALUES (%s, " + TS + ", 1)", ("TXSYM1",)),
    ("a", "sel-created", "SELECT sym, qty FROM t_created WHERE sym = %s", ("TXSYM1",)),
    ("a", "upd-created", "UPDATE t_created SET qty=2 WHERE sym = %s", ("TXSYM1",)),
    ("a", "sel-created2", "SELECT sym, qty FROM t_created WHERE sym = %s", ("TXSYM1",)),
    ("a", "commit", "COMMIT", ()),
])
add("update-key-to-arena-only", uq("t_updarena"), [
    ("a", "seed", "INSERT INTO t_updarena VALUES (1, %s, " + TS + ")", ("BASE1",)),
    ("a", "seed2", "INSERT INTO t_updarena VALUES (2, %s, " + TS + ")", ("BASE2",)),
    ("a", "begin", "BEGIN", ()),
    ("a", "upd", "UPDATE t_updarena SET sym=%s WHERE id=1", ("ARENAONLY",)),
    ("a", "ins-dup", "INSERT INTO t_updarena VALUES (3, %s, " + TS + ")", ("ARENAONLY",)),
    ("a", "commit", "COMMIT", ()),
])
add("update-key-then-reinsert-old", uq("t_reold"), [
    ("a", "seed", "INSERT INTO t_reold VALUES (1, %s, " + TS + ")", ("OLD",)),
    ("a", "begin", "BEGIN", ()),
    ("a", "upd", "UPDATE t_reold SET sym=%s WHERE id=1", ("NEW",)),
    ("a", "reins-old", "INSERT INTO t_reold VALUES (2, %s, " + TS + ")", ("OLD",)),
    ("a", "sel", "SELECT id, sym FROM t_reold ORDER BY id", ()),
    ("a", "commit", "COMMIT", ()),
])
add("delete-then-insert-same-key", pk("t_delins"), [
    ("a", "seed", "INSERT INTO t_delins VALUES (%s, " + TS + ", 1)", ("DELKEY",)),
    ("a", "begin", "BEGIN", ()),
    ("a", "del", "DELETE FROM t_delins WHERE sym = %s", ("DELKEY",)),
    ("a", "ins-again", "INSERT INTO t_delins VALUES (%s, " + TS + ", 2)", ("DELKEY",)),
    ("a", "ins-dup", "INSERT INTO t_delins VALUES (%s, " + TS + ", 3)", ("DELKEY",)),
    ("a", "commit", "COMMIT", ()),
])
add("post-begin-committed-dup", pk("t_postbegin"), [
    ("a", "seed", "INSERT INTO t_postbegin VALUES (%s, " + TS + ", 0)", ("LIVE1",)),
    ("a", "begin", "BEGIN", ()),
    ("b", "live-ins", "INSERT INTO t_postbegin VALUES (%s, " + TS + ", 2)", ("LIVE2",)),
    ("a", "a-ins-dup", "INSERT INTO t_postbegin VALUES (%s, " + TS + ", 3)", ("LIVE2",)),
    ("a", "commit", "COMMIT", ()),
])
add("savepoint-arena-update", uq("t_svar"), [
    ("a", "seed", "INSERT INTO t_svar VALUES (1, %s, " + TS + ")", ("SPOLD",)),
    ("a", "begin", "BEGIN", ()),
    ("a", "upd", "UPDATE t_svar SET sym=%s WHERE id=1", ("SPNEW",)),
    ("a", "sp", "SAVEPOINT sp", ()),
    ("a", "ins-dup", "INSERT INTO t_svar VALUES (2, %s, " + TS + ")", ("SPNEW",)),
    ("a", "rb", "ROLLBACK TO SAVEPOINT sp", ()),
    ("a", "ins-after-rb", "INSERT INTO t_svar VALUES (3, %s, " + TS + ")", ("SPNEW",)),
    ("a", "commit", "COMMIT", ()),
])
add("composite-symbol-key", (
    ["CREATE TABLE t_comp (sym SYMBOL, ts TIMESTAMP, qty LONG, PRIMARY KEY (sym, ts)) CLUSTER BY (sym)"],
    ["CREATE TABLE t_comp (sym TEXT, ts TIMESTAMP, qty BIGINT, PRIMARY KEY (sym, ts))"]), [
    ("a", "seed", "INSERT INTO t_comp VALUES (%s, " + TS + ", 1)", ("CPNEW",)),
    ("a", "begin", "BEGIN", ()),
    ("a", "upd", "UPDATE t_comp SET ts='2026-12-02 10:00:00' WHERE sym=%s", ("CPNEW",)),
    ("a", "reins-old", "INSERT INTO t_comp VALUES (%s, " + TS + ", 2)", ("CPNEW",)),
    ("a", "ins-dup", "INSERT INTO t_comp VALUES (%s, " + TS + ", 3)", ("CPNEW",)),
    ("a", "sel", "SELECT sym, ts, qty FROM t_comp ORDER BY qty", ()),
    ("a", "commit", "COMMIT", ()),
])
# big tx, > one block, 1000+ rows, then a duplicate key
add("big-tx-1200-rows", uq("t_big"), [
    ("a", "begin", "BEGIN", ()),
    ("a", "bulk", "BULK1200", ()),
    ("a", "sel-count", "SELECT COUNT(*) FROM t_big", ()),
    ("a", "ins-dup", "INSERT INTO t_big VALUES (9999, %s, " + TS + ")", ("B0",)),
    ("a", "commit", "COMMIT", ()),
])
# COPY in a tx (ES 0A000 known deviation; recorded, not counted as a fix regression)
add("copy-in-tx", uq("t_copy"), [
    ("a", "begin", "BEGIN", ()),
    ("a", "copy", "COPYIN", ()),
    ("a", "commit", "COMMIT", ()),
])


def random_script(seed, t):
    r = random.Random(seed)
    syms = [f"Z{seed}_{i}" for i in range(8)]
    steps = [("a", "begin", "BEGIN", ())]
    for i in range(r.randint(9, 15)):
        # keep random seeds single-session: a cross-session INSERT of the
        # same uncommitted key blocks on BOTH engines (PG semantics), which
        # is not a product bug and would stall the comparator.
        who = "a"
        op = r.choice(["ins", "ins", "dup", "upd", "sp", "rb", "ins"])
        s = r.choice(syms)
        if op in ("ins", "dup"):
            steps.append((who, f"{op}{i}",
                          f"INSERT INTO {t} VALUES ({r.randint(1,9999)}, %s, {TS})", (s,)))
        elif op == "upd":
            steps.append((who, f"u{i}", f"UPDATE {t} SET sym=%s WHERE id={r.randint(1,3)}",
                          (f"{s}U",)))
        elif op == "sp":
            steps.append(("a", f"s{i}", "SAVEPOINT sp", ()))
        elif op == "rb":
            steps.append(("a", f"r{i}", "ROLLBACK TO SAVEPOINT sp", ()))
    steps.append(("a", "commit", "COMMIT", ()))
    return steps


class Runner:
    def __init__(self, cl, pg_a, pg_b, negco):
        self.cl, self.pg, self.negco = cl, {"a": pg_a, "b": pg_b}, negco
        self.statements = 0
        self.mismatches = []

    def conns(self, ddls):
        lead = self.cl.wait_leader()
        es = {"a": self.cl.connect(lead), "b": self.cl.connect(lead)}
        pg = {"a": self.pg["a"], "b": self.pg["b"]}
        t = ddls[0][0].split()[2]
        ddls_res = []
        for conns, seq in ((es, ddls[0]), (pg, ddls[1])):
            ddls_res.append(outcome(lambda: conns["a"].execute("DROP TABLE IF EXISTS " + t)))
            ddls_res.append(outcome(lambda: conns["a"].execute("DROP TABLE IF EXISTS " + t + "_other")))
            for ddl in seq:
                ddls_res.append(outcome(lambda: conns["a"].execute(ddl)))
        if any(x[0] != "OK" for x in ddls_res):
            log("DDL FAIL", ddls_res)
        return es, pg, t

    def exec_one(self, eng, conns, who, label, sql, params):
        conn = conns[who]
        if sql == "BULK1200":
            for i in range(1200):
                conn.execute("INSERT INTO t_big VALUES (%s, %s, " + TS + ")", (i, f"B{i}"))
            return ("OK", None)
        if sql == "COPYIN":
            try:
                with conn.cursor().copy("COPY t_copy (id, sym, ts) FROM STDIN") as cp:
                    cp.write_row((10, "CPNEW", "2026-12-01 10:00:00"))
                    cp.write_row((11, "CPNEW", "2026-12-01 10:00:00"))
                return ("OK", None)
            except psycopg.Error as e:
                return (str(e.sqlstate or "?????"), str(e).splitlines()[0][:150])
        return outcome(lambda: conn.execute(sql, params) if params else conn.execute(sql))

    def run(self, name, ddls, steps):
        es, pg, t = self.conns(ddls)
        trace = []
        for who, label, sql, params in steps:
            r_e = self.exec_one("es", es, who, label, sql, params)
            r_p = self.exec_one("pg", pg, who, label, sql, params)
            self.statements += 2
            rec = r_e
            if self.negco and label in ("ins-dup", "a-ins-dup"):
                rec = ("99999", "injected")
            ok = rec[0] == r_p[0]
            trace.append(f"{who}:{label}:PG={r_p[0]}/ES={rec[0]}" + ("" if ok else " MISMATCH"))
            if not ok:
                self.mismatches.append((name, who, label, r_p[0], rec[0]))
        for c in es.values():
            outcome(lambda: c.execute("ROLLBACK"))
        for c in pg.values():
            outcome(lambda: c.execute("ROLLBACK"))
        sel = f"SELECT * FROM {t} ORDER BY 1"
        f_e = outcome(lambda: es["a"].execute(sel).fetchall())
        f_p = outcome(lambda: pg["a"].execute(sel).fetchall())
        content_ok = norm(f_e[1]) == norm(f_p[1])
        if not content_ok:
            self.mismatches.append((name, "a", "final-contents",
                                    str(norm(f_p[1]))[:120], str(norm(f_e[1]))[:120]))
        log(f"SCENARIO {name}: " + ", ".join(trace) + f" content={'OK' if content_ok else 'DIFF'}")
        for c in es.values(): c.close()
        return content_ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", default=BINARY)
    ap.add_argument("--out", required=True)
    ap.add_argument("--seeds", type=int, default=60)
    ap.add_argument("--negco", action="store_true")
    a = ap.parse_args()
    root = pathlib.Path(a.out).resolve()
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    cl = Cluster(root / "cluster", a.binary)
    cl.start()
    log(f"cluster started leader={cl.wait_leader()}")
    pg_a = psycopg.connect(f"host=127.0.0.1 port={PG_ORACLE} user=agent dbname=postgres "
                           f"connect_timeout=5", autocommit=True)
    pg_b = psycopg.connect(f"host=127.0.0.1 port={PG_ORACLE} user=agent dbname=postgres "
                           f"connect_timeout=5", autocommit=True)
    log("PG oracle:", pg_a.execute("select version()").fetchone()[0][:70])
    r = Runner(cl, pg_a, pg_b, a.negco)
    for name, ddls, steps in SCENARIOS:
        r.run(name, ddls, steps)
    diverged = 0
    for seed in range(5000, 5000 + a.seeds):
        t = f"z{seed}"
        ok = r.run(f"seed={seed}", uq(t), random_script(seed, t))
        if not ok: diverged += 1
    log(f"RANDOM seeds={a.seeds} diverged={diverged}")
    cl.stop()
    off = cl.collect_offline()
    log(f"OFFLINE sym_identical={diff_identical(off)} "
        f"sym_lens={[len(off['sym'][n]) for n in NODES]} verify={off['verify']}")
    if not diff_identical(off) or any(off["verify"][n] != 0 for n in NODES):
        r.mismatches.append(("offline", "-", "nodes", "identical", "diverged"))
    lid = cl.restart()
    r.run("post-restart-dup", pk("t_restart"), [
        ("a", "begin", "BEGIN", ()),
        ("a", "first", "INSERT INTO t_restart VALUES (%s, " + TS + ", 1)", ("RESTNEW",)),
        ("a", "dup", "INSERT INTO t_restart VALUES (%s, " + TS + ", 2)", ("RESTNEW",)),
        ("a", "commit", "COMMIT", ()),
    ])
    cl.stop()
    off2 = cl.collect_offline()
    log(f"AFTER RESTART leader={lid} sym_identical={diff_identical(off2)} "
        f"sym_lens={[len(off2['sym'][n]) for n in NODES]} verify={off2['verify']}")
    if not diff_identical(off2) or any(off2["verify"][n] != 0 for n in NODES):
        r.mismatches.append(("restart", "-", "nodes", "identical", "diverged"))
    summary = {"statements_compared": r.statements, "mismatches": r.mismatches,
               "seeds": a.seeds, "negco": a.negco, "offline": off, "after_restart": off2}
    (root / "result.json").write_text(json.dumps(summary, indent=1, default=str))
    log(f"SUMMARY statements={r.statements} mismatches={len(r.mismatches)} negco={a.negco}")
    for m in r.mismatches[:80]: log("  MISMATCH", m)
    pg_a.close(); pg_b.close()
    return 0 if a.negco == bool(r.mismatches) else 1


if __name__ == "__main__":
    sys.exit(main())

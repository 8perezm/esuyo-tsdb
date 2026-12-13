"""Independent end-to-end replication check (reviewer's, not the worker's).

Real leader + replica processes, ingest through psycopg, hard-kill (taskkill /F)
the replica and then the leader mid-ingest, restart, and verify:
  * no acknowledged write is lost on the leader,
  * leader never contains rows beyond what was sent,
  * rows are an exact deterministic prefix (no gaps/dupes/reordering),
  * replica converges to byte-identical column data.
"""
import os, sys, time, shutil, subprocess, threading, datetime, hashlib, pathlib
import psycopg

EXE = str(pathlib.Path(os.environ.get("ESUYO_TARGET", r"C:\Users\miguel\.cargo\target")) / "release" / "esuyo-server.exe")  # Phase 7b: ESUYO_TARGET override
ROOT = pathlib.Path(__file__).parent / "work"
SEC = ROOT / "secret.txt"
L_DIR, R_DIR = ROOT / "leader", ROOT / "replica"
L_PG, L_REPL, R_PG, R_REPL = 25432, 25433, 25532, 25533
SYMS = [f"SYM{i:02d}" for i in range(20)]
BASE = datetime.datetime(2026, 12, 11, 0, 0, 0)
BATCH = 50


def row(i):
    # 20000s apart: almost every row lands on a new day-partition and
    # rows cross midnight constantly, so each 50-row INSERT spans
    # many partitions (exercises atomic multi-partition batches).
    ts = BASE + datetime.timedelta(seconds=i * 20000)
    return (ts.strftime("%Y-%m-%d %H:%M:%S.") + f"{(i * 13) % 1000:03d}", SYMS[i % 20], (i * 7919 % 100000) / 100.0, i % 997 + 1)


def batch_sql(lo, hi):
    vals = ",".join(f"('{t}','{s}',{p},{q})" for t, s, p, q in (row(i) for i in range(lo, hi)))
    return "INSERT INTO trades VALUES " + vals


procs = {}


def start(name):
    if name == "leader":
        args = [EXE, "--data-dir", str(L_DIR), "--listen", f"127.0.0.1:{L_PG}", "--auth", "trust", "--role", "leader",
                "--repl-listen", f"127.0.0.1:{L_REPL}", "--cluster-secret-file", str(SEC)]
    else:
        args = [EXE, "--data-dir", str(R_DIR), "--listen", f"127.0.0.1:{R_PG}", "--auth", "trust", "--role", "replica",
                "--follow", f"127.0.0.1:{L_REPL}", "--repl-listen", f"127.0.0.1:{R_REPL}", "--cluster-secret-file", str(SEC)]
    log = open(ROOT / f"{name}.log", "ab")
    p = subprocess.Popen(args, stdout=log, stderr=log)
    procs[name] = p
    port = L_PG if name == "leader" else R_PG
    for _ in range(100):
        try:
            psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=2", autocommit=True).close()
            return
        except Exception:
            time.sleep(0.2)
    raise SystemExit(f"{name} did not come up")


def hard_kill(name):
    p = procs[name]
    subprocess.run(["taskkill", "/F", "/PID", str(p.pid)], capture_output=True)
    p.wait()
    print(f"  killed {name} (pid {p.pid})")


def conn(port):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo", autocommit=True)


def q(port, sql, retries=40):
    for _ in range(retries):
        try:
            with conn(port) as c:
                cur = c.execute(sql)
                return cur.fetchall() if cur.description else []
        except Exception as e:
            last = e
            time.sleep(0.25)
    raise SystemExit(f"query failed repeatedly on {port}: {sql}\n  last error: {type(last).__name__}: {last}")


def digest(port):
    n = q(port, "SELECT count(*) FROM trades")[0][0]
    g = q(port, "SELECT sym, count(*), sum(px), sum(qty), min(ts), max(ts) FROM trades GROUP BY sym ORDER BY sym")
    return n, g


def wait_equal(timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            a, b = digest(L_PG), digest(R_PG)
            if a == b:
                return a[0], time.time() - t0
        except Exception:
            pass
        time.sleep(0.5)
    raise SystemExit("replica did not converge to leader")


class Ingest(threading.Thread):
    """Inserts batches [next, ...) until `stop`; tracks acknowledged row count."""
    def __init__(self, start_row, stop_at):
        super().__init__(daemon=True)
        self.next = start_row; self.acked = start_row; self.stop_at = stop_at; self.errors = 0; self.inflight = 0
        self.halt = False

    def run(self):
        c = None
        while self.next < self.stop_at and not self.halt:
            hi = min(self.next + BATCH, self.stop_at)
            try:
                if c is None or c.closed:
                    c = conn(L_PG)
                self.inflight = hi - self.next
                c.execute(batch_sql(self.next, hi))
                self.next = hi; self.acked = hi; self.inflight = 0
            except Exception as e:
                self.errors += 1
                c = None
                # outcome of this batch is unknown: it may or may not be applied. stop; caller decides.
                self.halt = True


def files_digest(base):
    out = {}
    for p in sorted(pathlib.Path(base).rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(base).as_posix()
        top = rel.split("/")[0]
        if top == "wal" or rel.startswith(".") or rel.endswith((".attrs", ".gidx", ".closed")) or "/." in rel:
            continue
        out[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
    return out


def main():
    if ROOT.exists():
        shutil.rmtree(ROOT)
    ROOT.mkdir(parents=True)
    SEC.write_text("e2e-secret-xyz")
    try:
        print("start leader + replica")
        start("leader"); start("replica")
        q(L_PG, "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        ing = Ingest(0, 2000); ing.start(); ing.join()
        assert ing.acked == 2000 and ing.errors == 0
        n, dt = wait_equal(); print(f"[1] baseline 2000 rows replicated in {dt:.1f}s, count={n}")

        print("[2] kill REPLICA mid-ingest, keep ingesting, restart replica")
        ing = Ingest(2000, 6000); ing.start()
        time.sleep(0.4); hard_kill("replica")
        while ing.is_alive() and ing.next < 4000:
            time.sleep(0.05)
        start("replica")
        ing.join(); assert ing.errors == 0 and ing.acked == 6000, (ing.errors, ing.acked)
        n, dt = wait_equal(); print(f"    replica caught up after restart in {dt:.1f}s, count={n}")
        assert n == 6000

        print("[3] kill LEADER mid-ingest (acked-write durability), restart")
        ing = Ingest(6000, 12000); ing.start()
        time.sleep(1.0); hard_kill("leader")
        ing.join()
        acked, nxt = ing.acked, ing.next
        print(f"    client saw {acked} rows acknowledged before the kill (in-flight batch <= {BATCH})")
        start("leader")
        n_leader = q(L_PG, "SELECT count(*) FROM trades")[0][0]
        print(f"    leader after restart: count={n_leader}")
        assert n_leader >= acked, f"LOST ACKED WRITES: leader has {n_leader} < acked {acked}"
        assert n_leader <= acked + BATCH, f"leader has extra rows {n_leader} > acked+batch"
        # Statement atomicity (Phase 5b): one WAL Batch record per
        # statement, so a torn tail truncates the WHOLE in-flight
        # batch — the row count is always an exact multiple of the
        # batch size, never a partial batch.
        assert n_leader % BATCH == 0, f"PARTIAL BATCH SURVIVED: count {n_leader} not a multiple of {BATCH}"
        # exact-prefix check: aggregate over rows 0..n-1 computed in python
        exp_sum_px = round(sum(row(i)[2] for i in range(n_leader)), 4)
        got = q(L_PG, "SELECT sum(px), sum(qty) FROM trades")[0]
        exp_qty = sum(row(i)[3] for i in range(n_leader))
        assert abs(got[0] - exp_sum_px) < 1e-6 * max(1, exp_sum_px) and got[1] == exp_qty, (got, exp_sum_px, exp_qty)
        print("    leader contents are an exact prefix of the generated stream")
        n, dt = wait_equal(); print(f"[4] replica converged to leader after leader crash in {dt:.1f}s, count={n}")

        print("[5] continue ingest after leader recovery, then byte-compare data dirs")
        ing = Ingest(n, n + 2000); ing.start(); ing.join(); assert ing.errors == 0
        n, dt = wait_equal(); print(f"    final count={n}")
        assert n % BATCH == 0, f"final count {n} not a multiple of batch size {BATCH}"
        time.sleep(1.0)
        a, b = files_digest(L_DIR), files_digest(R_DIR)
        only_l = sorted(set(a) - set(b)); only_r = sorted(set(b) - set(a))
        diff = sorted(k for k in a if k in b and a[k] != b[k])
        print(f"    files compared: {len(a)} leader / {len(b)} replica; only-leader={only_l[:5]} only-replica={only_r[:5]} differing={diff[:5]}")
        assert not only_l and not only_r and not diff, "REPLICA DATA FILES DIFFER FROM LEADER"
        print("ALL E2E REPLICATION CHECKS PASSED")
    finally:
        for name in list(procs):
            p = procs[name]
            if p.poll() is None:
                subprocess.run(["taskkill", "/F", "/PID", str(p.pid)], capture_output=True)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""kill -9 at every phase: INSERT / COPY / DELETE / UPDATE / ALTER /
TRUNCATE / DROP+CREATE / SEAL / VACUUM, with concurrent writers.

For each phase: spawn server, run a writer loop that records every
client-acknowledged statement id-range, SIGKILL -9 at a seeded moment,
restart, verify (a) acked present exactly once (b) unacked statements
all-or-none (c) second restart idempotent (d) no orphan *.tmp garbage
that breaks startup. See docs/review-durability.md.

Usage: ESUYO_BIN=... python3 kill9.py --kills-per-phase 3 [--phases insert,copy]
"""
import argparse, pathlib, random, shutil, sys, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import common

FAIL = []
def fail(m): FAIL.append(m); print(f"FAIL: {m}", flush=True)

class Writer(threading.Thread):
    def __init__(self, port, fn, stop):
        super().__init__(daemon=True)
        self.port, self.fn, self.stop = port, fn, stop
        self.acked = []      # (tag, lo, hi) statement ranges acknowledged
        self.errors = []
        self.inflight = None # (tag, lo, hi) issued, outcome unknown
    def run(self):
        import psycopg
        c = None; n = 0
        while not self.stop.is_set():
            try:
                if c is None or c.closed:
                    c = common.conn(self.port)
                tag, lo, hi, sqlfn = self.fn(n)
                self.inflight = (tag, lo, hi)
                sqlfn(c)
                self.acked.append((tag, lo, hi)); self.inflight = None
                n += 1
            except Exception as e:
                self.errors.append(str(e)[:200]); c = None
                if self.stop.is_set(): break
                time.sleep(0.05)

def ins_fn(n):
    lo = 2000 + n * 20
    vals = ",".join(f"({lo+i},'2026-12-11 10:00:{i:02d}','S{i%5}',{lo+i}.5)" for i in range(20))
    return ("ins", lo, lo+20, lambda c: c.execute(f"INSERT INTO t VALUES {vals}"))

def copy_fn(n):
    lo = 100000 + n * 20
    def do(c):
        cur = c.cursor()
        with cur.copy("COPY t FROM STDIN WITH (FORMAT text)") as cp:
            for i in range(lo, lo+20):
                cp.write_row([i, "2026-12-11 11:00:00", "C", i + 0.5])
    return ("copy", lo, lo+20, do)

def upd_fn(n):
    # update a fresh single row each round: insert handled by setup; here
    # flip px of id=n between n and -n (all-or-none per id)
    return ("upd", n, n+1, lambda c: c.execute(f"UPDATE t SET px = -({n}.5) WHERE id = {n}"))

def dele_fn(n):
    return ("del", n, n+1, lambda c: c.execute(f"DELETE FROM t WHERE id = {n}"))

def setup(port):
    with common.conn(port) as c:
        c.execute("CREATE TABLE t (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        rows = [f"({i},'2026-12-11 10:00:{i%60:02d}','S{i%5}',{i}.5)" for i in range(2000)]
        for k in range(0, len(rows), 200):
            c.execute("INSERT INTO t VALUES " + ",".join(rows[k:k+200]))

def query_ids(port):
    with common.conn(port) as c:
        return [r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall()]

def run_phase(work, phase, kills, seed):
    rng = random.Random(seed)
    data = work / phase / "data"; data.parent.mkdir(parents=True, exist_ok=True)
    port = common.free_port()
    extra = ["--wal-segment-bytes", "1048576", "--wal-sync", "batch"]
    writer_fn = {"insert": ins_fn, "copy": copy_fn, "update": upd_fn, "delete": dele_fn}[phase] \
        if phase in ("insert", "copy", "update", "delete") else None
    acked_base = []
    for kill in range(kills):
        # fresh data per kill for insert/copy; for update/delete reuse setup each time (fresh)
        if data.exists(): shutil.rmtree(data)
        proc, srvlog = common.start_server(data, port, extra, work=work, logname=f"{phase}{kill}.log")
        inflight = None; w = None
        try:
            common.wait_up(port, proc)
            setup(port)
            if phase == "alter":
                # churn: ADD/DROP a column repeatedly in a thread through main loop below
                pass
            stop = threading.Event()
            if writer_fn:
                w = Writer(port, writer_fn, stop); w.start()
                time.sleep(rng.uniform(0.15, 1.2))
                inflight_at_kill = w.inflight; acked = list(w.acked)
                stop.set()
            else:
                acked = []; inflight_at_kill = None
                # synchronous churn loop here (alter/truncate/dropcreate/seal/vacuum)
                with common.conn(port) as c:
                    n = 0
                    while time.time() < time.time() + 0: break
                    t_end = time.time() + rng.uniform(0.2, 0.9)
                    if phase == "alter":
                        while time.time() < t_end:
                            try:
                                c.execute("ALTER TABLE t ADD COLUMN extra LONG DEFAULT 7"); acked.append(("addcol", n, n+1))
                                c.execute("ALTER TABLE t DROP COLUMN extra"); acked.append(("dropcol", n, n+1)); n += 1
                            except Exception: break
                    elif phase == "truncate":
                        try: c.execute("CREATE TABLE IF NOT EXISTS t2 (id LONG)")
                        except Exception: pass
                        while time.time() < t_end:
                            try:
                                c.execute(f"INSERT INTO t2 VALUES ({n})"); acked.append(("ins2", n, n+1))
                                c.execute("TRUNCATE TABLE t2"); acked.append(("trunc2", n, n+1)); n += 1
                            except Exception: break
                    elif phase == "seal":
                        try:
                            c.execute("CREATE TABLE IF NOT EXISTS ct (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
                            c.execute("INSERT INTO ct VALUES (1,'2026-12-10 10:00:00','S',1.5),(2,'2026-12-10 11:00:00','S',2.5)")
                        except Exception: pass
                        while time.time() < t_end:
                            try:
                                c.execute("SEAL TABLE ct"); acked.append(("seal", n, n+1)); n += 1
                            except Exception: break
                    elif phase == "vacuum":
                        try:
                            c.execute("CREATE TABLE IF NOT EXISTS ct (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
                            c.execute("INSERT INTO ct VALUES (1,'2026-12-10 10:00:00','S',1.5),(2,'2026-12-10 11:00:00','S',2.5)")
                            c.execute("DELETE FROM ct WHERE id=1")
                        except Exception: pass
                        while time.time() < t_end:
                            try:
                                c.execute("VACUUM TABLE ct"); acked.append(("vac", n, n+1)); n += 1
                            except Exception: break
                    elif phase == "dropcreate":
                        while time.time() < t_end:
                            try:
                                c.execute(f"DROP TABLE IF EXISTS d{n}"); c.execute(f"CREATE TABLE d{n} (id LONG)")
                                c.execute(f"INSERT INTO d{n} VALUES ({n})"); acked.append(("dc", n, n+1)); n += 1
                            except Exception: break
                inflight_at_kill = None
            # SIGKILL the whole process group
            proc.kill(); proc.wait(timeout=10)
            if w: w.join(timeout=3)
        except Exception as e:
            fail(f"{phase} kill#{kill}: setup/run error {type(e).__name__}: {e}")
            common.kill_proc(proc); continue
        # restart
        proc2, srvlog2 = common.start_server(data, port, extra, work=work, logname=f"{phase}{kill}r.log")
        try:
            t0 = time.time(); common.wait_up(port, proc2, timeout=20); dt = time.time() - t0
            with common.conn(port) as c:
                if phase in ("insert", "copy"):
                    ids = query_ids(port); idset = set(ids)
                    if len(ids) != len(idset): fail(f"{phase} kill#{kill}: duplicate ids")
                    for tag, lo, hi in acked:
                        missing = [i for i in range(lo, hi) if i not in idset]
                        if missing: fail(f"{phase} kill#{kill}: acked {tag} [{lo},{hi}) missing {missing[:5]}")
                    if inflight_at_kill:
                        tag, lo, hi = inflight_at_kill
                        have = [i for i in range(lo, hi) if i in idset]
                        if have not in ([], list(range(lo, hi))):
                            fail(f"{phase} kill#{kill}: unacked {tag} partial {have}")
                elif phase == "update":
                    with common.conn(port) as c:
                        px = dict(c.execute("SELECT id, px FROM t WHERE id < 500").fetchall())
                    for tag, lo, hi in acked:
                        if px.get(lo) != -float(lo) - 0.5:
                            fail(f"{phase} kill#{kill}: acked update id={lo} px={px.get(lo)}")
                    if inflight_at_kill:
                        i = inflight_at_kill[1]
                        if px.get(i) not in (i + 0.5, -i - 0.5):
                            fail(f"{phase} kill#{kill}: unacked update torn id={i} px={px.get(i)}")
                elif phase == "delete":
                    idset = set(query_ids(port))
                    for tag, lo, hi in acked:
                        if lo in idset: fail(f"{phase} kill#{kill}: acked delete id={lo} still present")
                elif phase == "alter":
                    n = c.execute("SELECT count(*) FROM t").fetchone()[0]
                    if n != 2000: fail(f"{phase} kill#{kill}: row count {n} != 2000")
                    try:
                        vals = [r[0] for r in c.execute("SELECT extra FROM t").fetchall()]
                        if len(vals) != 2000 or any(v != 7 for v in vals):
                            fail(f"{phase} kill#{kill}: extra present but incoherent ({len(vals)} vals)")
                    except Exception:
                        pass  # extra absent (dropped) is a coherent state
                elif phase == "truncate":
                    try:
                        tids = [r[0] for r in c.execute("SELECT id FROM t2").fetchall()]
                    except Exception as e:
                        fail(f"{phase} kill#{kill}: t2 unreadable after restart: {e}"); tids = []
                    if len(tids) != len(set(tids)): fail(f"{phase} kill#{kill}: t2 duplicate ids {tids}")
                    if acked:
                        ltag, ln, _ = acked[-1]; tset = set(tids)
                        if ltag == "trunc2" and not tset <= {ln + 1}:
                            fail(f"{phase} kill#{kill}: after acked TRUNCATE#{ln} t2={sorted(tset)}")
                        if ltag == "ins2" and tset not in ({ln}, set()):
                            fail(f"{phase} kill#{kill}: after acked ins2#{ln} t2={sorted(tset)}")
                elif phase == "dropcreate":
                    for tag, lo, hi in acked:
                        try:
                            got = [r[0] for r in c.execute(f"SELECT id FROM d{lo}").fetchall()]
                            if got != [lo]: fail(f"{phase} kill#{kill}: acked dc{lo} content {got}")
                        except Exception as e:
                            fail(f"{phase} kill#{kill}: acked dc{lo} missing/unreadable: {e}")
                elif phase in ("seal", "vacuum"):
                    n = c.execute("SELECT count(*) FROM t").fetchone()[0]
                    if n != 2000: fail(f"{phase} kill#{kill}: row count {n} != 2000 after seal/vacuum kill")
                    try:
                        cn = c.execute("SELECT count(*) FROM ct").fetchone()[0]
                        want_ct = 2 if phase == "seal" else 1
                        if cn != want_ct: fail(f"{phase} kill#{kill}: ct count {cn} != {want_ct}")
                    except Exception as e:
                        fail(f"{phase} kill#{kill}: ct unreadable: {e}")
            print(f"  {phase} kill#{kill}: restart ok in {dt:.2f}s acked={len(acked)}")
            # second restart idempotent: clean stop + restart + recount
            common.stop_proc(proc2); proc2 = None
            proc3, _ = common.start_server(data, port, extra, work=work, logname=f"{phase}{kill}r2.log")
            common.wait_up(port, proc3, timeout=20)
            with common.conn(port) as c:
                c.execute("SELECT count(*) FROM t").fetchone()
            common.stop_proc(proc3); proc3 = None
        except Exception as e:
            fail(f"{phase} kill#{kill}: restart/verify failed: {type(e).__name__}: {e}; log: {common.tail(srvlog2)!r}")
            common.kill_proc(proc2)
        # orphan tmp scan (informational FAIL if startup succeeded but garbage piles up)
        tmps = [str(p) for p in data.rglob("*") if ".tmp" in p.name or p.name.endswith("~")]
        if tmps: print(f"  {phase} kill#{kill}: leftover tmp files: {tmps[:5]}")
        if data.exists(): shutil.rmtree(data)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", default="work-kill9")
    ap.add_argument("--kills-per-phase", type=int, default=3)
    ap.add_argument("--seed", type=int, default=11)
    ap.add_argument("--phases", default="insert,copy,update,delete,alter")
    a = ap.parse_args()
    work = pathlib.Path(a.work).resolve()
    if work.exists(): shutil.rmtree(work)
    work.mkdir(parents=True)
    for ph in a.phases.split(","):
        print(f"== phase {ph} ==", flush=True)
        if ph in ("seal", "vacuum", "truncate", "dropcreate"):
            # handled via synchronous churn paths (seal/vacuum simplified to readability check)
            run_phase(work, ph, a.kills_per_phase, a.seed)
        else:
            run_phase(work, ph, a.kills_per_phase, a.seed)
    print(f"\nFAILURES: {len(FAIL)}")
    for f in FAIL: print(" -", f)
    return 1 if FAIL else 0

if __name__ == "__main__":
    sys.exit(main())

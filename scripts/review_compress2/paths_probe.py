#!/usr/bin/env python3
"""Independent probe for execution-time symbol interning on a replicated leader.

For a given SQL ``--path`` the harness runs a writer lane that introduces
brand-new SYMBOL strings on the leader while a maintenance lane cycles
INSERT AAPL -> SEAL -> VACUUM -> COMPRESS on a separate table.  If the leader
interns a new symbol at execution time (ahead of its commit record's log
position) while followers intern at apply in log order, the global symbol
dictionaries diverge and the COMPRESS layout fence fail-stops followers.

The check compares, on every node: the ordered ``sym`` dictionary, ALL
``.layout`` files (CRC), applied_seq, row counts, and ``admin verify-data``.
It prints N (maint cycles attempted, writer ops) and exits 0 only when all
nodes are byte-identical and no node failed-stop.

Ports 22500-22549 only.  Usage:
  paths_probe.py --binary B --out D --path PATH --cycles N --seconds S
"""
import argparse, hashlib, json, os, pathlib, random, shutil, subprocess, sys, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg

NODES = (1, 2, 3)
PG = {n: 22500 + n for n in NODES}
RAFT = {n: 22503 + n for n in NODES}


def kv(text):
    out = {}
    for line in text.splitlines():
        k, sep, v = line.partition("=")
        if sep:
            out[k.strip()] = v.strip()
    return out


class W:
    def __init__(self, args):
        self.args = args
        self.root = pathlib.Path(os.path.abspath(args.out))
        shutil.rmtree(self.root, ignore_errors=True)
        self.root.mkdir(parents=True, exist_ok=True)
        self.sec = self.root / "secret.txt"
        self.sec.write_text("review-compress1-secret\n")
        self.dirs = {n: self.root / f"node{n}" for n in NODES}
        self.procs = {}
        self.stop = threading.Event()
        self.failed = []
        self.cycles = 0
        self.ops = 0
        self.lock = threading.Lock()

    def cmd(self, n, *extra):
        return [self.args.binary, "admin", "--addr", f"127.0.0.1:{RAFT[n]}",
                *extra, "--cluster-secret-file", str(self.sec)]

    def start(self, n):
        a = [self.args.binary, "--data-dir", str(self.dirs[n]),
             "--listen", f"127.0.0.1:{PG[n]}", "--auth", "trust", "--user", "esuyo",
             "--max-connections", "100", "--raft-id", str(n),
             "--raft-listen", f"127.0.0.1:{RAFT[n]}",
             "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
             "--raft-read-mode", "readindex", "--cluster-secret-file", str(self.sec)]
        for p in NODES:
            a += ["--raft-peer", f"{p}=127.0.0.1:{PG[p]}@127.0.0.1:{RAFT[p]}"]
        self.procs[n] = cu.spawn(a, self.root / f"node{n}.log")
        end = time.time() + 120
        while time.time() < end:
            if self.procs[n].poll() is not None:
                raise SystemExit(f"node{n} exited {self.procs[n].returncode}")
            try:
                self.connect(n).close()
                return
            except Exception:
                time.sleep(0.2)
        raise SystemExit(f"node{n} never listened")

    def connect(self, n):
        return psycopg.connect(f"host=127.0.0.1 port={PG[n]} user=esuyo dbname=esuyo connect_timeout=5", autocommit=True)

    def status(self, n):
        try:
            r = subprocess.run(self.cmd(n, "status"), capture_output=True, text=True, timeout=10)
            return kv(r.stdout)
        except Exception as e:
            return {"_err": str(e)}

    def leader(self):
        for n in NODES:
            if self.procs.get(n) and self.procs[n].poll() is None and self.status(n).get("raft_state") == "leader":
                return n
        return None

    def note(self, msg):
        with self.lock:
            if not self.failed:
                self.failed.append(msg)
                print("FAIL:", msg, flush=True)
            self.stop.set()

    def check_failed(self):
        for n in NODES:
            st = self.status(n)
            if "failed" in str(st.get("raft_state", "")):
                self.note(f"node{n} failed-stop {st}")
                return True
        return False

    def writer(self, path):
        rnd = random.Random(77)
        conn = None
        n = 0
        base = rnd.choice(["AAPL", "MSFT", "NVDA", "GOOG", "TSLA"])
        try:
            while not self.stop.is_set():
                n += 1
                try:
                    if conn is None or conn.closed:
                        conn = self.connect(self.leader())
                    sym = f"{path.upper()}NEW{n}"
                    self.do_path(conn, path, sym, n, rnd, base)
                    with self.lock:
                        self.ops += 1
                    # widen the execution-time intern window before the
                    # next writer's record/apply lands
                    if self.args.slower:
                        time.sleep(0.20)
                except Exception as e:
                    if not self.stop.is_set():
                        self.note(f"writer n={n}: {type(e).__name__}: {e}")
                    try:
                        conn.close()
                    except Exception:
                        pass
                    conn = None
                    time.sleep(0.3)
        finally:
            try:
                if conn: conn.close()
            except Exception:
                pass

    def do_path(self, c, path, sym, n, rnd, base):
        px = rnd.random() * 500
        if path == "autocommit_insert":
            c.execute("INSERT INTO events VALUES ('2026-12-05 10:00:00',%s,%s,%s)", (sym, px, n))
        elif path == "copy":
            rows = [(f"2026-12-05 10:{i%60:02d}:{(i*7)%60:02d}", f"{sym}_{i}", rnd.random()*500, i) for i in range(40)]
            with c.cursor().copy("COPY events (ts, sym, px, qty) FROM STDIN") as cp:
                for r in rows: cp.write_row(r)
        elif path == "update":
            # autocommit UPDATE of committed sentinel rows with a new symbol
            c.execute("UPDATE uptab SET sym=%s WHERE qty < 1000", (sym,))
        elif path == "on_conflict":
            # keyed table: DO UPDATE introduces a new successor symbol;
            # replicated UPDATE runs under record capture and calls
            # publish_captured_successors (live intern residual).
            c.execute("INSERT INTO ktab VALUES ('2026-12-05 10:00:00',%s,%s,%s) "
                      "ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym",
                      (sym, px, n % 40))
            # note: qty is the arbiter key; first insert then conflict below
        elif path == "insert_select":
            c.execute("INSERT INTO events SELECT '2026-12-05 11:00:00',%s,%s,%s FROM events LIMIT 2", (sym, px, n))
        elif path == "alter_default":
            c.execute(f"ALTER TABLE events ADD COLUMN IF NOT EXISTS d{n%3} SYMBOL DEFAULT '{sym}'")
            c.execute("INSERT INTO events (ts, sym, px, qty) VALUES ('2026-12-05 12:00:00',%s,%s,%s)", (base, px, n))
        elif path == "explicit_tx":
            with c.transaction():
                c.execute("INSERT INTO events VALUES ('2026-12-06 10:00:00',%s,%s,%s)", (sym, px, n))
                if n % 3 == 0:
                    c.execute("UPDATE uptab SET sym=%s WHERE qty=999999", (f"{sym}U",))
                # keep the block open so other lanes' records log before
                # this block's commit record (the divergence window)
                if self.args.slower:
                    time.sleep(0.25)
        elif path == "explicit_tx_returning":
            with c.transaction():
                c.execute("INSERT INTO events VALUES ('2026-12-06 10:00:00',%s,%s,%s) RETURNING sym", (sym, px, n)).fetchone()
        elif path == "explicit_tx_insert_select":
            with c.transaction():
                c.execute("INSERT INTO events SELECT '2026-12-06 11:00:00',%s,%s,%s FROM events LIMIT 2", (sym, px, n))
        elif path == "explicit_tx_on_conflict":
            with c.transaction():
                c.execute("INSERT INTO ktab VALUES ('2026-12-05 10:00:00',%s,%s,%s) "
                          "ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym", (sym, px, n % 40))
        else:
            raise SystemExit(f"unknown path {path}")

    def maint(self):
        rnd = random.Random(1000)
        conn = None
        r = 0
        od, md, mt = "2026-11-14", "2026-11-15", "wedge_maint"
        try:
            while not self.stop.is_set() and r < self.args.cycles:
                if conn is None or conn.closed:
                    conn = self.connect(self.leader())
                try:
                    conn.execute(f"CREATE TABLE IF NOT EXISTS {mt} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
                    if r % 3 == 2:
                        conn.execute(f"INSERT INTO {mt} VALUES ('{od} 10:00:00','AAPL',%s,%s),('{od} 10:01:00','MSFT',%s,%s),('{od} 10:02:00','AAPL',%s,%s)" % (
                            rnd.random()*500, rnd.randint(1,1000), rnd.random()*500, rnd.randint(1,1000), rnd.random()*500, rnd.randint(1,1000)))
                        conn.execute(f"DELETE FROM {mt} WHERE qty < 400")
                    else:
                        conn.execute(f"INSERT INTO {mt} VALUES ('{od} 10:00:00','AAPL',%s,%s)" % (rnd.random()*500, rnd.randint(1,1000)))
                    conn.execute(f"INSERT INTO {mt} VALUES ('{md} 10:00:00','AAPL',%s,%s)" % (rnd.random()*500, rnd.randint(1,1000)))
                    conn.execute(f"SEAL TABLE {mt}")
                    conn.execute(f"VACUUM TABLE {mt} FOR DATE '{od}'")
                    conn.execute(f"COMPRESS TABLE {mt} FOR DATE '{od}'")
                    conn.execute(f"SELECT COUNT(*) FROM {mt}").fetchone()
                    conn.execute(f"DROP TABLE IF EXISTS {mt}")
                    with self.lock:
                        self.cycles += 1
                    if self.cycles % 10 == 0:
                        print(f"maint cycle r={r} ok (total {self.cycles})", flush=True)
                    if self.check_failed(): return
                except Exception as e:
                    self.note(f"maint r={r}: {type(e).__name__}: {e}")
                    return
                r += 1
        finally:
            try:
                if conn: conn.close()
            except Exception: pass

    def sha(self, p):
        try: return hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()[:12]
        except Exception: return "-"

    def collect(self):
        """Gather live state (call BEFORE stopping nodes)."""
        data = {"sym": {}, "layouts": {}, "seq": {}, "counts": {}, "verify": {}, "failed_stop": {}}
        for n in NODES:
            p = self.dirs[n] / "sym"
            data["sym"][n] = p.read_text(errors="replace").splitlines() if p.exists() else []
            lay = {}
            for f in sorted((self.dirs[n]).rglob(".layout")):
                lay[str(f.relative_to(self.dirs[n]))] = f.read_text(errors="replace").strip()
            data["layouts"][n] = lay
            data["seq"][n] = self.status(n).get("applied_seq")
            data["failed_stop"][n] = "failed" in str(self.status(n).get("raft_state", ""))
            try:
                with self.connect(n) as c:
                    data["counts"][n] = c.execute("SELECT COUNT(*), COALESCE(SUM(qty),0) FROM events").fetchone()
            except Exception as e:
                data["counts"][n] = str(e)
        return data

    def verify_all(self, data):
        for n in NODES:
            data["verify"][n] = subprocess.run(
                [self.args.binary, "admin", "verify-data", str(self.dirs[n])],
                capture_output=True, text=True, timeout=300).returncode

    def run(self):
        for n in NODES: self.start(n)
        lid = None
        t0 = time.time()
        while time.time() - t0 < 120 and lid is None:
            lid = self.leader(); time.sleep(0.25)
        if lid is None: raise SystemExit("no leader")
        print(f"leader={lid}", flush=True)
        with self.connect(lid) as c:
            c.execute("CREATE TABLE events (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
            c.execute("CREATE TABLE uptab (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
            c.execute("CREATE TABLE ktab (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, PRIMARY KEY(qty)) CLUSTER BY (sym)")
            c.execute("INSERT INTO events VALUES ('2026-12-01 10:00:00','SENTINEL',1.0,999999)")
            c.execute("INSERT INTO uptab VALUES ('2026-12-01 10:00:00','SENTINEL',1.0,100)")
            for q in range(40):
                c.execute("INSERT INTO ktab VALUES ('2026-12-01 10:00:00','SENTINEL',1.0,%s)", (q,))
        threads = [threading.Thread(target=self.maint, daemon=True),
                   threading.Thread(target=self.writer, args=(self.args.path,), daemon=True)]
        for t in threads: t.start()
        end = time.time() + self.args.seconds
        while time.time() < end and not self.stop.is_set():
            time.sleep(2)
            if self.check_failed(): break
            if self.cycles >= self.args.cycles: break
        self.stop.set()
        for t in threads: t.join(timeout=10)
        data = self.collect()
        for n, p in list(self.procs.items()):
            try:
                if p.poll() is None: p.terminate()
            except Exception: pass
        time.sleep(1)
        self.verify_all(data)
        (self.root / "result.json").write_text(json.dumps(data, indent=1, default=str))
        sym_ok = len({tuple(data["sym"][n]) for n in NODES}) == 1
        lay_ok = len({tuple(sorted(data["layouts"][n].items())) for n in NODES}) == 1
        seq_ok = len({str(data["seq"][n]) for n in NODES}) == 1
        cnt_ok = len({str(data["counts"][n]) for n in NODES}) == 1
        ver_ok = all(data["verify"][n] == 0 for n in NODES)
        fs_ok = not any(data["failed_stop"].values()) and not self.failed
        print(f"N cycles={self.cycles} writer_ops={self.ops}", flush=True)
        print(f"sym_identical={sym_ok} layouts_identical={lay_ok} seq_identical={seq_ok} "
              f"counts_identical={cnt_ok} verify={data['verify']} failed_stop={data['failed_stop']}", flush=True)
        print(f"sym lens={[len(data['sym'][n]) for n in NODES]} seq={data['seq']}", flush=True)
        print(f"failures={self.failed}", flush=True)
        ok = sym_ok and lay_ok and seq_ok and cnt_ok and ver_ok and fs_ok
        print("RESULT " + ("PASS" if ok else "FAIL"), flush=True)
        return 0 if ok else 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--path", required=True)
    ap.add_argument("--cycles", type=int, default=30)
    ap.add_argument("--seconds", type=int, default=180)
    ap.add_argument("--slower", action="store_true")
    a = ap.parse_args()
    w = W(a)
    try:
        return w.run()
    finally:
        for n, p in list(w.procs.items()):
            try:
                if p.poll() is None:
                    p.terminate(); p.wait(timeout=10)
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())

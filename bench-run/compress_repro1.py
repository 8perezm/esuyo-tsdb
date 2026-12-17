#!/usr/bin/env python3
"""COMPRESS layout-CRC repro (fix/compress1): soak-shaped maint lane
(same-name DROP+CREATE cycles: insert od+md -> SEAL -> VACUUM -> COMPRESS)
under concurrent INSERT/COPY/explicit-tx lanes introducing new symbols.
Runs until COMPRESS fails / failed-stop / cycles cap. On failure it
stops nodes by PID and preserves data dirs for layout/sym diffing.
Ports: pg 22401-22403, raft 22404-22406 (22400-22449 range).
"""
import argparse, hashlib, os, pathlib, random, subprocess, sys, threading, time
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

class W:
    def __init__(self, args):
        self.args = args
        self.root = pathlib.Path(os.path.abspath(args.out))
        self.root.mkdir(parents=True, exist_ok=True)
        self.sec = self.root / "secret.txt"
        self.sec.write_text("compress1-secret\n")
        self.dirs = {n: self.root / f"node{n}" for n in NODE_IDS}
        self.pg = {n: 22400 + n for n in NODE_IDS}
        self.raft = {n: 22403 + n for n in NODE_IDS}
        self.procs = {}
        self.stop = threading.Event()
        self.failed = []
        self.cycles_ok = 0
        self.lock = threading.Lock()

    def start_node(self, nid):
        a = [self.args.binary, "--data-dir", str(self.dirs[nid]),
             "--listen", f"127.0.0.1:{self.pg[nid]}", "--auth", "trust",
             "--user", "esuyo", "--max-connections", "100",
             "--raft-id", str(nid), "--raft-listen", f"127.0.0.1:{self.raft[nid]}",
             "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
             "--raft-read-mode", "readindex", "--cluster-secret-file", str(self.sec)]
        for p in NODE_IDS:
            a += ["--raft-peer", f"{p}=127.0.0.1:{self.pg[p]}@127.0.0.1:{self.raft[p]}"]
        proc = cu.spawn(a, self.root / f"node{nid}.log")
        self.procs[nid] = proc
        deadline = time.time() + 120
        while time.time() < deadline:
            if proc.poll() is not None:
                raise SystemExit(f"node{nid} exited {proc.returncode}")
            try:
                psycopg.connect(f"host=127.0.0.1 port={self.pg[nid]} user=esuyo dbname=esuyo connect_timeout=2", autocommit=True).close()
                return
            except Exception:
                time.sleep(0.2)
        raise SystemExit(f"node{nid} never listened")

    def status(self, nid):
        try:
            out = subprocess.run([self.args.binary, "admin", "--addr", f"127.0.0.1:{self.raft[nid]}",
                                  "status", "--cluster-secret-file", str(self.sec)],
                                 capture_output=True, text=True, timeout=10)
            return parse_status(out.stdout)
        except Exception as e:
            return {"_err": str(e)}

    def leader(self):
        for n in NODE_IDS:
            if self.status(n).get("raft_state") == "leader":
                return n
        return None

    def connect(self, nid):
        return psycopg.connect(f"host=127.0.0.1 port={self.pg[nid]} user=esuyo dbname=esuyo connect_timeout=5", autocommit=True)

    def note_fail(self, msg):
        with self.lock:
            if not self.failed:
                self.failed.append(msg)
                print(f"FAIL: {msg}", flush=True)
            self.stop.set()

    def check_failed_stop(self):
        for n in NODE_IDS:
            st = self.status(n)
            if "failed" in str(st.get("raft_state", "")):
                self.note_fail(f"node{n} failed-stop: {st}")
                return True
        return False

    def maint_lane(self, lid):
        od, md = "2026-11-14", "2026-11-15"
        mt = "wedge_maint"
        rnd = random.Random(1000 + lid)
        conn = None
        r = 0
        try:
            while not self.stop.is_set() and r < self.args.cycles:
                if conn is None:
                    conn = self.connect(self.leader())
                cur = conn.cursor()
                try:
                    cur.execute(f"CREATE TABLE IF NOT EXISTS {mt} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
                    if r % 3 == 2:
                        # delete-bearing cycle: vacuum-on-seal path also exercised
                        cur.execute(f"INSERT INTO {mt} VALUES ('{od} 10:00:00','AAPL',%s,%s),('{od} 10:01:00','MSFT',%s,%s),('{od} 10:02:00','AAPL',%s,%s)" % (
                            rnd.random()*500, rnd.randint(1,1000), rnd.random()*500, rnd.randint(1,1000), rnd.random()*500, rnd.randint(1,1000)))
                        cur.execute(f"DELETE FROM {mt} WHERE qty < 400")
                    else:
                        cur.execute(f"INSERT INTO {mt} VALUES ('{od} 10:00:00','AAPL',%s,%s)" % (rnd.random()*500, rnd.randint(1,1000)))
                    cur.execute(f"INSERT INTO {mt} VALUES ('{md} 10:00:00','AAPL',%s,%s)" % (rnd.random()*500, rnd.randint(1,1000)))
                    cur.execute(f"SEAL TABLE {mt}")
                    cur.execute(f"VACUUM TABLE {mt} FOR DATE '{od}'")
                    cur.execute(f"COMPRESS TABLE {mt} FOR DATE '{od}'")
                    cur.execute(f"SELECT COUNT(*) FROM {mt}").fetchone()
                    cur.execute(f"DROP TABLE IF EXISTS {mt}")
                    with self.lock:
                        self.cycles_ok += 1
                    if r % 10 == 0:
                        print(f"maint cycle {r} ok (total {self.cycles_ok})", flush=True)
                    if self.check_failed_stop():
                        return
                except Exception as e:
                    self.note_fail(f"maint cycle {r}: {e}")
                    return
                r += 1
        finally:
            try:
                if conn: conn.close()
            except Exception:
                pass

    def bg_lane(self, lid):
        rnd = random.Random(2000 + lid)
        conn = None
        n = 0
        syms = ["AAPL", "MSFT", "GOOG", "AMZN", "TSLA", "NVDA", "META", "NFLX"]
        while not self.stop.is_set():
            n += 1
            try:
                if conn is None:
                    conn = self.connect(self.leader())
                mode = lid % 3
                if mode == 0:
                    s = rnd.choice(syms) if n % 7 else f"NEW{n}"
                    conn.execute("INSERT INTO events VALUES ('2026-12-05 10:00:00',%s,%s,%s)", (s, rnd.random()*500, n % 1000))
                elif mode == 1:
                    rows = [(f"2026-12-05 10:{i%60:02d}:{(i*7)%60:02d}", rnd.choice(syms) if i % 11 else f"COPYNEW{n}_{i}", rnd.random()*500, i) for i in range(120)]
                    with conn.cursor().copy("COPY events (ts, sym, px, qty) FROM STDIN") as cp:
                        for row in rows:
                            cp.write_row(row)
                else:
                    s = rnd.choice(syms) if n % 5 else f"TXNEW{n}"
                    with conn.transaction():
                        conn.execute("INSERT INTO events VALUES ('2026-12-06 10:00:00',%s,%s,%s)", (s, rnd.random()*500, n))
                        if n % 3 == 0:
                            # explicit-tx UPDATE of a committed sentinel row,
                            # introducing a brand-new symbol; sleep widens the
                            # window for lane 0 to intern NEW symbols first
                            conn.execute("UPDATE events SET sym=%s WHERE qty=999999", (f"TXUPD{n}",))
                            time.sleep(0.25)
                        conn.execute("INSERT INTO events VALUES ('2026-12-06 11:00:00',%s,%s,%s)", (rnd.choice(syms), rnd.random()*500, n + 1))
            except Exception as e:
                if not self.stop.is_set():
                    self.note_fail(f"bg lid={lid} n={n}: {e}")
                try:
                    if conn: conn.close()
                except Exception:
                    pass
                conn = None
                time.sleep(0.5)
        try:
            if conn: conn.close()
        except Exception:
            pass

    def run(self):
        for n in NODE_IDS:
            self.start_node(n)
        lid = None
        t0 = time.time()
        while time.time() - t0 < 120 and lid is None:
            lid = self.leader()
            time.sleep(0.25)
        if lid is None:
            raise SystemExit("no leader")
        print(f"leader={lid}", flush=True)
        with self.connect(lid) as c:
            c.execute("CREATE TABLE events (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
            c.execute("INSERT INTO events VALUES ('2026-12-01 10:00:00','SENTINEL',1.0,999999)")
        threads = [threading.Thread(target=self.maint_lane, args=(0,), daemon=True)]
        for i in self.args.lanes:
            threads.append(threading.Thread(target=self.bg_lane, args=(i,), daemon=True))
        for t in threads: t.start()
        # watchdog: poll failed-stop; stop at deadline
        deadline = time.time() + self.args.seconds
        while time.time() < deadline and not self.stop.is_set():
            time.sleep(2)
            self.check_failed_stop()
            with self.lock:
                if self.cycles_ok >= self.args.cycles:
                    break
        self.stop.set()
        for t in threads: t.join(timeout=10)
        failed = bool(self.failed)
        print(f"cycles_ok={self.cycles_ok} failed={self.failed}", flush=True)
        if failed:
            # preserve dirs; stop nodes by PID, then diff layout/sym artifacts
            cu.terminate_all(self.procs)
            time.sleep(1)
            self.diff_dirs()
            print("RESULT FAIL", flush=True)
            return 1
        # success path: convergence + counts + verify
        seqs = {}
        t0 = time.time()
        while time.time() - t0 < 120:
            seqs = {n: int(self.status(n).get("applied_seq") or 0) for n in NODE_IDS}
            if len(set(seqs.values())) == 1 and seqs[1] > 0:
                break
            time.sleep(2)
        print(f"applied_seq={seqs}", flush=True)
        per = {}
        for n in NODE_IDS:
            try:
                with self.connect(n) as c:
                    per[n] = c.execute("SELECT COUNT(*), COALESCE(SUM(qty),0) FROM events").fetchone()
            except Exception as e:
                per[n] = f"error {e}"
        identical = len({str(v) for v in per.values()}) == 1
        print(f"events per node: {per} identical={identical}", flush=True)
        cu.terminate_all(self.procs)
        verify = {}
        for n in NODE_IDS:
            r = subprocess.run([self.args.binary, "admin", "verify-data", str(self.dirs[n])], capture_output=True, text=True, timeout=300)
            verify[n] = r.returncode
        print(f"verify={verify}", flush=True)
        ok = identical and all(v == 0 for v in verify.values()) and len(set(seqs.values())) == 1
        print("RESULT " + ("PASS" if ok else "FAIL"), flush=True)
        return 0 if ok else 1

    def sha(self, p):
        try:
            return hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()[:12]
        except Exception:
            return "-"

    def diff_dirs(self):
        out = self.root / "diff-report.txt"
        lines = []
        # global sym dictionary per node
        for n in NODE_IDS:
            p = self.dirs[n] / "sym"
            txt = p.read_text(errors="replace").splitlines() if p.exists() else []
            lines.append(f"node{n} sym dict ({len(txt)}): {txt[:40]}")
        # any .layout files under date dirs
        layouts = {}
        for n in NODE_IDS:
            m = {}
            for f in sorted(self.dirs[n].rglob(".layout")):
                rel = str(f.relative_to(self.dirs[n]))
                m[rel] = (f.read_text(errors="replace").strip(), self.sha(f))
            layouts[n] = m
            lines.append(f"node{n} layouts: {m}")
        allkeys = set()
        for m in layouts.values(): allkeys |= set(m)
        for k in sorted(allkeys):
            vals = {n: layouts[n].get(k) for n in NODE_IDS}
            if len({str(v) for v in vals.values()}) > 1:
                lines.append(f"LAYOUT DIFF {k}: {vals}")
        # file-set diff for maint/events partitions (names+sizes+sha)
        for n in NODE_IDS:
            pass
        keys = {}
        for n in NODE_IDS:
            s = set()
            for f in self.dirs[n].rglob("*"):
                if f.is_file():
                    s.add(str(f.relative_to(self.dirs[n])))
            keys[n] = s
        for n in (2, 3):
            only1 = sorted(keys[1] - keys[n]); onlyn = sorted(keys[n] - keys[1])
            lines.append(f"node1 vs node{n}: only-leader={only1[:20]} only-follower={onlyn[:20]}")
            diffsha = [k for k in sorted(keys[1] & keys[n]) if self.sha(self.dirs[1]/k) != self.sha(self.dirs[n]/k)]
            lines.append(f"node1 vs node{n}: sha-diff files ({len(diffsha)}): {diffsha[:40]}")
        txt = "\n".join(lines)
        out.write_text(txt)
        print(txt[:6000], flush=True)
        print(f"full diff in {out}", flush=True)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--lanes", type=str, default="0,1,2")
    ap.add_argument("--cycles", type=int, default=30)
    ap.add_argument("--seconds", type=int, default=600)
    args = ap.parse_args()
    args.lanes = [int(x) for x in args.lanes.split(",") if x.strip() != ""]
    w = W(args)
    try:
        return w.run()
    finally:
        # terminate only our own procs if still running (idempotent-ish)
        for n, p in list(w.procs.items()):
            try:
                if p.poll() is None:
                    p.terminate()
            except Exception:
                pass

if __name__ == "__main__":
    raise SystemExit(main())

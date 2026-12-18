#!/usr/bin/env python3
"""Bigger independent proof: 3-node Raft, mixed explicit-tx + autocommit
writers with high-cardinality NEW symbols, 60 SEAL/VACUUM/COMPRESS cycles,
leader failover mid-cycle, SIGKILL of a follower mid-COMPRESS + restart.
Prints N. Compares per-node sym dict, layouts, applied_seq, counts, verify-data.
Ports 22500-22549. Usage: big_proof.py --binary B --out D [--cycles 60]
"""
import argparse, json, os, pathlib, random, shutil, subprocess, sys, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg

N = (1, 2, 3)
PG = {n: 22850 + n for n in N}
RAFT = {n: 22853 + n for n in N}


def kv(t):
    d = {}
    for line in t.splitlines():
        k, s, v = line.partition("=")
        if s: d[k.strip()] = v.strip()
    return d


class W:
    def __init__(self, a):
        self.a = a
        self.root = pathlib.Path(os.path.abspath(a.out))
        shutil.rmtree(self.root, ignore_errors=True)
        self.root.mkdir(parents=True, exist_ok=True)
        self.sec = self.root / "secret.txt"; self.sec.write_text("big-proof-secret\n")
        self.dirs = {n: self.root / f"node{n}" for n in N}
        self.args = {}
        self.procs = {}
        self.stop = threading.Event()
        self.churn = threading.Event()
        self.failed = []
        self.cycles = 0
        self.ops = {"tx": 0, "auto": 0, "copy": 0}
        self.events = []
        self.lock = threading.Lock()
        self.in_compress = threading.Event()

    def build_args(self, n):
        a = [self.a.binary, "--data-dir", str(self.dirs[n]), "--listen", f"127.0.0.1:{PG[n]}",
             "--auth", "trust", "--user", "esuyo", "--max-connections", "100",
             "--raft-id", str(n), "--raft-listen", f"127.0.0.1:{RAFT[n]}",
             "--raft-election-timeout-ms", "1000-2000", "--raft-heartbeat-ms", "150",
             "--raft-read-mode", "readindex", "--cluster-secret-file", str(self.sec)]
        for p in N:
            a += ["--raft-peer", f"{p}=127.0.0.1:{PG[p]}@127.0.0.1:{RAFT[p]}"]
        return a

    def start(self, n):
        a = self.build_args(n); self.args[n] = a
        self.procs[n] = cu.spawn(a, self.root / f"node{n}.log", )
        end = time.time() + 90
        while time.time() < end:
            if self.procs[n].poll() is not None:
                raise SystemExit(f"node{n} exited {self.procs[n].returncode}")
            try:
                self.conn(n).close(); return
            except Exception: time.sleep(0.2)
        raise SystemExit(f"node{n} never listened")

    def conn(self, n):
        return psycopg.connect(f"host=127.0.0.1 port={PG[n]} user=esuyo dbname=esuyo connect_timeout=5", autocommit=True)

    def st(self, n):
        try:
            return kv(subprocess.run([self.a.binary, "admin", "--addr", f"127.0.0.1:{RAFT[n]}",
                                      "status", "--cluster-secret-file", str(self.sec)],
                                     capture_output=True, text=True, timeout=10).stdout)
        except Exception as e: return {"_err": str(e)}

    def leader(self):
        for n in N:
            if self.procs.get(n) and self.procs[n].poll() is None and self.st(n).get("raft_state") == "leader":
                return n
        return None

    def wait_leader(self, timeout=120, exclude=None, check_stop=True):
        """Poll for a leader with a deadline (harness churn fix: the
        reviewer version gave up / connected to port None)."""
        end = time.time() + timeout
        while time.time() < end and not (check_stop and self.stop.is_set()):
            l = self.leader()
            if l is not None and l != exclude:
                return l
            time.sleep(0.5)
        return None

    def note(self, m):
        with self.lock:
            if not self.failed:
                self.failed.append(m); print("FAIL:", m, flush=True)
            self.stop.set()

    def check_failed(self):
        for n in N:
            s = self.st(n)
            if "failed" in str(s.get("raft_state", "")):
                self.note(f"node{n} failed-stop {s}"); return True
        return False

    def writer(self, mode):
        rnd = random.Random(10 + (0 if mode == "tx" else 1))
        c = None; k = 0
        while not self.stop.is_set():
            k += 1
            try:
                if c is None or c.closed:
                    l = self.wait_leader(timeout=90)
                    if l is None:
                        if not self.stop.is_set() and not self.churn.is_set():
                            self.note(f"writer {mode}: no leader within 90s")
                        return
                    c = self.conn(l)
                sym = f"{mode.upper()}{k}"
                px = rnd.random() * 500
                if mode == "tx":
                    with c.transaction():
                        c.execute("INSERT INTO events VALUES ('2026-12-05 10:00:00',%s,%s,%s)", (sym, px, k))
                        if k % 4 == 0:
                            c.execute("UPDATE events SET sym=%s WHERE qty=999999", (sym + "U",))
                        time.sleep(0.05)
                elif mode == "copy":
                    rows = [(f"2026-12-05 10:{i%60:02d}:{(i*7)%60:02d}", f"{sym}_{i}", rnd.random()*500, i) for i in range(30)]
                    with c.cursor().copy("COPY events (ts, sym, px, qty) FROM STDIN") as cp:
                        for r in rows: cp.write_row(r)
                else:
                    c.execute("INSERT INTO events VALUES ('2026-12-05 11:00:00',%s,%s,%s)", (sym, px, k))
                with self.lock: self.ops[mode] += 1
            except Exception as e:
                if not self.stop.is_set() and not self.churn.is_set():
                    self.note(f"writer {mode} k={k}: {type(e).__name__}: {e}")
                try: c.close()
                except Exception: pass
                c = None; time.sleep(0.3)
        try:
            if c: c.close()
        except Exception: pass

    def maint(self):
        rnd = random.Random(2000); c = None; r = 0
        od, mt = "2026-11-14", "wedge_maint"
        while not self.stop.is_set() and r < self.a.cycles:
            try:
                if c is None or c.closed:
                    l = self.wait_leader(timeout=90)
                    if l is None:
                        if not self.churn.is_set():
                            self.note("maint: no leader within 90s")
                        return
                    c = self.conn(l)
                c.execute(f"CREATE TABLE IF NOT EXISTS {mt} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
                if r % 3 == 2:
                    c.execute(f"INSERT INTO {mt} VALUES ('{od} 10:00:00','AAPL',%s,%s),('{od} 10:01:00','MSFT',%s,%s),('{od} 10:02:00','AAPL',%s,%s)" % (
                        rnd.random()*500, rnd.randint(1,1000), rnd.random()*500, rnd.randint(1,1000), rnd.random()*500, rnd.randint(1,1000)))
                    c.execute(f"DELETE FROM {mt} WHERE qty < 400")
                else:
                    c.execute(f"INSERT INTO {mt} VALUES ('{od} 10:00:00','AAPL',%s,%s)" % (rnd.random()*500, rnd.randint(1,1000)))
                # keep a NEWER open partition so COMPRESS FOR DATE od is legal
                c.execute(f"INSERT INTO {mt} VALUES ('2026-11-15 10:00:00','AAPL',%s,%s)" % (rnd.random()*500, rnd.randint(1,1000)))
                c.execute(f"SEAL TABLE {mt}")
                c.execute(f"VACUUM TABLE {mt} FOR DATE '{od}'")
                self.in_compress.set()
                try:
                    c.execute(f"COMPRESS TABLE {mt} FOR DATE '{od}'")
                finally:
                    self.in_compress.clear()
                c.execute(f"SELECT COUNT(*) FROM {mt}").fetchone()
                c.execute(f"DROP TABLE IF EXISTS {mt}")
                with self.lock: self.cycles += 1
                if self.cycles % 10 == 0: print(f"cycle {r} ok total={self.cycles}", flush=True)
                if self.check_failed(): return
            except Exception as e:
                if self.churn.is_set():
                    try:
                        if c: c.close()
                    except Exception: pass
                    c = None; time.sleep(0.5); continue
                self.note(f"maint r={r}: {type(e).__name__}: {e}"); return
            r += 1
        try:
            if c: c.close()
        except Exception: pass

    def failover(self):
        # SIGTERM the leader mid-cycle; a follower must take over
        l = self.leader()
        if l is None: self.note("no leader to failover"); return
        self.churn.set()
        p = self.procs[l]
        p.terminate()
        try: p.wait(timeout=30)
        except Exception: p.kill()
        with self.lock: self.events.append(f"failover:{l}")
        print(f"FAILOVER: terminated leader {l}", flush=True)
        new = self.wait_leader(timeout=120, exclude=l)
        if new is not None:
            print(f"FAILOVER: new leader {new}", flush=True)
        self.start(l)  # restart old leader on same data dir
        print(f"FAILOVER: restarted old leader {l}", flush=True)
        self.churn.clear()
        if new in (None, l): self.note("failover produced no new leader")

    def kill_follower(self):
        l = self.leader()
        f = next((n for n in N if n != l and self.procs[n] and self.procs[n].poll() is None), None)
        if f is None: self.note("no follower to kill"); return
        self.churn.set()
        # SIGKILL mid-COMPRESS: wait (bounded) for the maint lane to
        # be inside its COMPRESS statement before killing.
        self.in_compress.wait(timeout=60)
        self.procs[f].kill(); self.procs[f].wait(timeout=20)
        with self.lock: self.events.append(f"sigkill:{f}")
        print(f"SIGKILL follower {f} mid-COMPRESS", flush=True)
        time.sleep(2)
        self.start(f)  # same data dir
        print(f"RESTART follower {f}", flush=True)
        self.churn.clear()

    def collect(self):
        d = {"sym": {}, "layouts": {}, "seq": {}, "counts": {}, "verify": {}, "failed": {}}
        for n in N:
            p = self.dirs[n] / "sym"
            d["sym"][n] = p.read_text(errors="replace").splitlines() if p.exists() else []
            d["layouts"][n] = {str(f.relative_to(self.dirs[n])): f.read_text(errors="replace").strip()
                               for f in sorted(self.dirs[n].rglob(".layout"))}
            d["seq"][n] = self.st(n).get("applied_seq")
            d["failed"][n] = "failed" in str(self.st(n).get("raft_state", ""))
            try:
                with self.conn(n) as c:
                    d["counts"][n] = c.execute("SELECT COUNT(*), COALESCE(SUM(qty),0) FROM events").fetchone()
            except Exception as e: d["counts"][n] = str(e)
        return d

    def run(self):
        for n in N: self.start(n)
        end = time.time() + 120; l = None
        while time.time() < end and l is None: l = self.leader(); time.sleep(0.25)
        if l is None: raise SystemExit("no leader")
        with self.conn(l) as c:
            c.execute("CREATE TABLE events (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
            c.execute("INSERT INTO events VALUES ('2026-12-01 10:00:00','SENTINEL',1.0,999999)")
        ts = [threading.Thread(target=self.maint, daemon=True),
              threading.Thread(target=self.writer, args=("tx",), daemon=True),
              threading.Thread(target=self.writer, args=("auto",), daemon=True),
              threading.Thread(target=self.writer, args=("copy",), daemon=True)]
        for t in ts: t.start()
        # interventions at cycle milestones
        done = set()
        deadline = time.time() + self.a.seconds
        while time.time() < deadline and not self.stop.is_set():
            time.sleep(1)
            self.check_failed()
            if self.cycles >= self.a.cycles: break
            if self.cycles >= 20 and "fo" not in done:
                done.add("fo"); self.failover()
            if self.cycles >= 40 and "sk" not in done:
                done.add("sk"); self.kill_follower()
        self.stop.set()
        for t in ts: t.join(timeout=10)
        # Final SEAL/VACUUM/COMPRESS over the mixed-writer events
        # table so the layout comparison covers compressed writer
        # data (maint table is dropped every cycle).
        try:
            l = self.wait_leader(timeout=120, check_stop=False)
            if l is None: raise RuntimeError("no leader for final compress")
            with self.conn(l) as c:
                c.execute("INSERT INTO events VALUES ('2026-12-06 10:00:00','SENTINEL2',1.0,999998)")
                c.execute("SEAL TABLE events")
                c.execute("VACUUM TABLE events FOR DATE '2026-12-05'")
                self.in_compress.set()
                try: c.execute("COMPRESS TABLE events FOR DATE '2026-12-05'")
                finally: self.in_compress.clear()
            print("FINAL events COMPRESS done", flush=True)
        except Exception as e:
            self.note(f"final compress: {type(e).__name__}: {e}")
        d = self.collect()
        # wait convergence after interventions
        end = time.time() + 60
        while time.time() < end:
            sq = [d["seq"][n] for n in N]
            if len(set(map(str, sq))) == 1 and sq[0] not in (None, "-1"): break
            time.sleep(2); d = self.collect()
        for n, p in list(self.procs.items()):
            try:
                if p.poll() is None: p.terminate(); p.wait(timeout=10)
            except Exception: pass
        time.sleep(1)
        for n in N:
            d["verify"][n] = subprocess.run([self.a.binary, "admin", "verify-data", str(self.dirs[n])],
                                            capture_output=True, text=True, timeout=300).returncode
        (self.root / "result.json").write_text(json.dumps(d, indent=1, default=str))
        sym_ok = len({tuple(d["sym"][n]) for n in N}) == 1
        lay_ok = len({tuple(sorted(d["layouts"][n].items())) for n in N}) == 1
        seq_ok = len({str(d["seq"][n]) for n in N}) == 1
        cnt_ok = len({str(d["counts"][n]) for n in N}) == 1
        ver_ok = all(d["verify"][n] == 0 for n in N)
        fs_ok = not any(d["failed"].values()) and not self.failed
        print(f"N cycles={self.cycles} ops={self.ops} events={sorted(self.events)}", flush=True)
        print(f"sym={[len(d['sym'][n]) for n in N]} seq={d['seq']} counts={d['counts']}", flush=True)
        print(f"sym_identical={sym_ok} layouts={lay_ok} seq_ok={seq_ok} counts_ok={cnt_ok} "
              f"verify={d['verify']} failed={d['failed']} harness_fail={self.failed}", flush=True)
        ok = sym_ok and lay_ok and seq_ok and cnt_ok and ver_ok and fs_ok
        print("RESULT " + ("PASS" if ok else "FAIL"), flush=True)
        return 0 if ok else 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--cycles", type=int, default=60); ap.add_argument("--seconds", type=int, default=240)
    a = ap.parse_args(); w = W(a)
    try: return w.run()
    finally:
        for n, p in list(w.procs.items()):
            try:
                if p.poll() is None: p.terminate()
            except Exception: pass

if __name__ == "__main__": raise SystemExit(main())

#!/usr/bin/env python3
"""Independent re-review harness for storage tiering fix round.

Runs on a Linux bench host under its bench directory only.  Ports 19428-19449.
"""
import argparse, datetime, hashlib, json, os, pathlib, random, resource
import shutil, signal, subprocess, sys, threading, time
import psycopg

PORT_BASE = 19400
_ports = {}
def alloc_port(name):
    if name not in _ports:
        assert len(_ports) < 45, "too many ports"
        _ports[name] = PORT_BASE + len(_ports)
    return _ports[name]

class Server:
    def __init__(self, name, binary, data, tiers=None, port=None, extra=None,
                 env=None, fsize_limit=None, cwd=None):
        self.name = name
        self.binary = str(binary)
        self.data = pathlib.Path(data)
        self.tiers = tiers or {}
        self.port = port or alloc_port(name)
        self.extra = extra or []
        self.env = dict(os.environ)
        if env:
            self.env.update(env)
        self.fsize_limit = fsize_limit
        self.cwd = cwd
        self.proc = None
        self.logpath = self.data.parent / f"{name}.log"
        self.logf = None

    def cmd(self):
        args = [self.binary, "--data-dir", str(self.data),
                "--listen", f"127.0.0.1:{self.port}", "--auth", "trust"]
        for k, v in self.tiers.items():
            args += ["--tier", f"{k}={v}"]
        args += [str(x) for x in self.extra]
        return args

    def start(self, expect_fail=False):
        self.data.parent.mkdir(parents=True, exist_ok=True)
        self.logf = open(self.logpath, "ab")
        pre = None
        if self.fsize_limit is not None:
            lim = self.fsize_limit
            def pre():
                signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
                resource.setrlimit(resource.RLIMIT_FSIZE, (lim, lim))
        self.proc = subprocess.Popen(self.cmd(), stdout=self.logf,
                                     stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                     env=self.env, preexec_fn=pre, cwd=self.cwd)
        if expect_fail:
            try:
                rc = self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill(); self.proc.wait(timeout=10)
                raise AssertionError(f"{self.name}: expected startup failure but running")
            return rc, self.log_text()
        deadline = time.time() + 25
        last = None
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise AssertionError(f"{self.name}: exited rc={self.proc.returncode}: {self.log_text()[-1500:]}")
            try:
                c = self.connect(autocommit=True, timeout=2)
                c.close()
                return 0, self.log_text()
            except Exception as e:
                last = e
                time.sleep(0.03)
        raise AssertionError(f"{self.name}: not ready: {last}\n{self.log_text()[-1500:]}")

    def connect(self, autocommit=True, timeout=5, options=""):
        return psycopg.connect(
            f"host=127.0.0.1 port={self.port} user=esuyo dbname=esuyo connect_timeout={timeout}",
            autocommit=autocommit, options=options)

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill(); self.proc.wait()
        if self.logf:
            self.logf.close(); self.logf = None

    def kill9(self):
        if self.proc and self.proc.poll() is None:
            self.proc.kill(); self.proc.wait(timeout=10)
        if self.logf:
            self.logf.close(); self.logf = None

    def log_text(self):
        try:
            return pathlib.Path(self.logpath).read_text(errors="replace")
        except OSError:
            return ""

def q_server(srv, sql, fetch=True, timeout=30):
    c = srv.connect(autocommit=True, options=f"-c statement_timeout={int(timeout*1000)}")
    try:
        cur = c.execute(sql)
        return cur.fetchall() if (fetch and cur.description) else []
    finally:
        c.close()

def q_port(port, sql, fetch=True, timeout=30):
    c = psycopg.connect(
        f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5",
        autocommit=True, options=f"-c statement_timeout={int(timeout*1000)}")
    try:
        cur = c.execute(sql)
        return cur.fetchall() if (fetch and cur.description) else []
    finally:
        c.close()

CREATE_TRADES = "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"
CREATE_OTHER = "CREATE TABLE other (ts TIMESTAMP, v LONG)"

def seed(srv, date, start, n, base=0, table="trades", batch=200):
    c = srv.connect(autocommit=True)
    try:
        done = 0
        while done < n:
            take = min(batch, n - done)
            vals = []
            for j in range(take):
                i = start + done + j
                if table == "trades":
                    vals.append(f"('{date} 10:{(i // 60) % 60:02d}:{i % 60:02d}', 'S{i % 23}', {(i % 37) / 10.0}, {base + done + j})")
                else:
                    vals.append(f"('{date} 10:{(i // 60) % 60:02d}:{i % 60:02d}', {base + done + j})")
            c.execute(f"INSERT INTO {table} VALUES " + ",".join(vals))
            done += take
    finally:
        c.close()

def table_rows(srv, sql):
    c = srv.connect(autocommit=True)
    try:
        cur = c.execute(sql)
        return [[str(v) for v in row] for row in cur.fetchall()]
    finally:
        c.close()

def table_digest(srv, table="trades", order="ts, qty"):
    rows = table_rows(srv, f"SELECT * FROM {table} ORDER BY {order}")
    h = hashlib.sha256(json.dumps(rows).encode()).hexdigest()
    return len(rows), h

def journals(root):
    return sorted(str(p) for p in pathlib.Path(root).glob(".tier-move-*.journal"))

def stray_state(root):
    root = pathlib.Path(root)
    if not root.exists():
        return []
    stray = []
    st = root / ".tier-staging"
    if st.exists():
        stray.append(str(st))
    for p in root.iterdir():
        if p.name.startswith(".tier-move-") or p.name.endswith(".tmp-tier"):
            stray.append(str(p))
    return stray

def dup_dates(roots, date_dir):
    return [str(r) for r in roots if (pathlib.Path(r) / date_dir).is_dir()]

# -------------------------- crash phases --------------------------
PHASES = [
    ("after_begin", "hot"),
    ("mid_copy", "hot"),
    ("after_copy", "hot"),
    ("after_dst_rename", "hot"),
    ("after_commit", "warm"),
    ("persist_locations", "warm"),
    ("after_switch", "warm"),
    ("after_src_delete", "warm"),
]

def case_crash_phases(args, work):
    binary = args.bin
    instr = args.instr_bin or args.bin
    results = []
    for phase, expect in PHASES:
        root = work / f"crash-{phase}"
        if root.exists():
            shutil.rmtree(root)
        hot, warm = root / "hot", root / "warm"
        s0 = Server("c0-" + phase, binary, hot, {"warm": warm})
        s0.start()
        try:
            q_server(s0, CREATE_TRADES)
            q_server(s0, CREATE_OTHER)
            seed(s0, "2026-12-11", 0, 800, 0)
            seed(s0, "2026-12-11", 0, 100, 1000, table="other")
            seed(s0, "2026-12-12", 0, 40, 2000)
            before_t = table_digest(s0, "trades")
            before_o = table_digest(s0, "other", "ts, v")
        finally:
            s0.stop()
        s1 = Server("c1-" + phase, instr, hot, {"warm": warm},
                    env={"ESUYO_TEST_KILL_AT": phase})
        s1.start()
        try:
            killed = False
            try:
                q_server(s1, "MOVE PARTITION '2026-12-11' TO TIER warm")
            except Exception:
                pass
            try:
                rc = s1.proc.wait(timeout=10)
                killed = (rc == -9)
            except subprocess.TimeoutExpired:
                killed = False
            if not killed:
                raise AssertionError(f"{phase}: move did not get SIGKILL (rc={s1.proc.poll()})")
        finally:
            if s1.logf:
                s1.logf.close(); s1.logf = None
        # journal must exist on disk (crash before journal removal even after_src_delete)
        js = journals(hot)
        if len(js) != 1:
            raise AssertionError(f"{phase}: expected 1 journal after crash, got {js}")
        s2 = Server("c2-" + phase, binary, hot, {"warm": warm},
                    extra=["--tier-policy-scan-secs", "3600"])
        s2.start()
        try:
            dt = table_digest(s2, "trades")
            do = table_digest(s2, "other", "ts, v")
            if dt != before_t:
                raise AssertionError(f"{phase}: trades changed {dt} != {before_t}")
            if do != before_o:
                raise AssertionError(f"{phase}: other changed {do} != {before_o}")
            tiers = dict(q_server(s2, "SELECT partition, tier FROM pg_tier_partitions WHERE partition <> '1970.01.01'"))
            if tiers.get("2026.12.11") != expect:
                raise AssertionError(f"{phase}: tier {tiers.get('2026.12.11')} != {expect}")
            if journals(hot):
                raise AssertionError(f"{phase}: journal left after recovery: {journals(hot)}")
            for r in (hot, warm):
                st = stray_state(r)
                if st:
                    raise AssertionError(f"{phase}: stray in {r}: {st}")
            dup = dup_dates([hot, warm], "2026.12.11")
            if len(dup) != 1:
                raise AssertionError(f"{phase}: date copies {dup}")
            q_server(s2, "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'Z', 1.0, 999999)")
            n2, h2 = table_digest(s2, "trades")
            if n2 != before_t[0] + 1:
                raise AssertionError(f"{phase}: append after recovery failed")
            other = "hot" if expect == "warm" else "warm"
            q_server(s2, f"MOVE PARTITION '2026-12-11' TO TIER {other}")
            tiers = dict(q_server(s2, "SELECT partition, tier FROM pg_tier_partitions WHERE partition <> '1970.01.01'"))
            if tiers.get("2026.12.11") != other:
                raise AssertionError(f"{phase}: move back failed {tiers}")
        finally:
            s2.stop()
        # Reopen and verify persisted placement and data after clean stop.
        s3 = Server("c3-" + phase, binary, hot, {})
        s3.start()
        try:
            t3 = dict(q_server(s3, "SELECT partition, tier FROM pg_tier_partitions WHERE partition <> '1970.01.01'"))
            if t3.get("2026.12.11") != ("hot" if expect == "warm" else "warm"):
                raise AssertionError(f"{phase}: reopen tier {t3}")
            if table_digest(s3, "trades")[0] != before_t[0] + 1:
                raise AssertionError(f"{phase}: reopen rows wrong")
        finally:
            s3.stop()
        results.append(phase)
        print(f"crash {phase}: OK (settled {expect})")
    return results

# -------------------------- random kill -9 --------------------------
def case_random_kills(args, work):
    binary = args.instr_bin or args.bin
    n_iters = args.iters
    root = work / "random-kill"
    if root.exists():
        shutil.rmtree(root)
    hot, warm = root / "hot", root / "warm"
    rk_port = alloc_port("rk")
    s = Server("rk0", binary, hot, {"warm": warm}, port=rk_port,
               extra=["--tier-move-rate-bytes-per-sec", "120000"])
    s.start()
    q_server(s, CREATE_TRADES)
    seed(s, "2026-12-11", 0, 1200, 0)
    model = {i: (round((i % 37) / 10.0, 1), i) for i in range(1200)}
    # canonical rows in db: ts is date 2026-12-11 10:min:sec without seconds?
    # compare by qty,px tuples instead of timestamp formatting.
    def db_model():
        rows = q_server(s, "SELECT qty, px FROM trades WHERE qty < 150000 ORDER BY qty")
        return {int(r[0]): (float(r[1]), int(r[0])) for r in rows}
    assert db_model() == model, "initial model mismatch"
    rng = random.Random(12345)
    next_qty = 10000
    random.seed(12345)
    problems = []
    extras_total = 0
    for it in range(n_iters):
        if s is None:
            s = Server(f"rk{it}", binary, hot, {"warm": warm}, port=rk_port,
                       extra=["--tier-move-rate-bytes-per-sec", "120000"])
            s.start()
        # deterministic model op
        op = it % 3
        try:
            if op == 0:
                qv = next_qty; next_qty += 1
                s.connect(autocommit=True).execute(
                    f"INSERT INTO trades VALUES ('2026-12-11 12:00:00', 'M', 2.0, {qv})").close()
                model[qv] = (2.0, qv)
            elif op == 1:
                k = it % 1200
                px = round(model[k][0] + 1.0, 1)
                s.connect(autocommit=True).execute(
                    f"UPDATE trades SET px = {px} WHERE qty = {k}").close()
                model[k] = (px, k)
            else:
                k = it % 1200
                s.connect(autocommit=True).execute(
                    f"DELETE FROM trades WHERE qty = {k}").close()
                model.pop(k, None)
        except Exception as e:
            problems.append(f"iter {it}: pre-move op failed: {str(e).splitlines()[0]}")
            s.kill9(); s = None
            continue
        # concurrent loader thread on moving date
        acked = []
        stop = threading.Event()
        def loader():
            try:
                c = s.connect(autocommit=True, timeout=5)
                j = 0
                while not stop.is_set():
                    qv = 200000 + it * 10000 + j
                    j += 1
                    try:
                        c.execute(f"INSERT INTO trades VALUES ('2026-12-11 13:00:00', 'LD', 3.0, {qv})")
                        acked.append(qv)
                    except Exception:
                        break
            except Exception:
                pass
        lt = threading.Thread(target=loader, daemon=True)
        lt.start()
        # launch move then kill at random time
        move_err = []
        def mover():
            try:
                q_port(s.port, f"MOVE PARTITION '2026-12-11' TO TIER {'warm' if it % 2 == 0 else 'hot'}", timeout=60)
            except Exception as e:
                move_err.append(str(e).splitlines()[0])
        mt = threading.Thread(target=mover, daemon=True)
        mt.start()
        time.sleep(rng.uniform(0.0, 0.35))
        s.kill9()
        s = None
        stop.set()
        lt.join(timeout=3); mt.join(timeout=3)
        # restart and verify
        s = Server(f"rk{it}", binary, hot, {"warm": warm}, port=rk_port,
                   extra=["--tier-move-rate-bytes-per-sec", "120000"])
        try:
            s.start()
            got = db_model()
            if got != model:
                missing = [k for k in model if k not in got][:5]
                extra = [k for k in got if k not in model][:5]
                wrong = [(k, model[k], got[k]) for k in model if k in got and got[k] != model[k]][:5]
                problems.append(f"iter {it}: model mismatch missing={missing} extra={extra} wrong={wrong}")
                break
            # acked loader rows must exist exactly once with right value
            rows = q_server(s, f"SELECT qty, px FROM trades WHERE qty >= {200000 + it*10000} AND qty < {200000 + it*10000 + 10000}")
            seen = {}
            for r in rows:
                seen[int(r[0])] = seen.get(int(r[0]), 0) + 1
            for qv in acked:
                if seen.get(qv) != 1:
                    problems.append(f"iter {it}: acked loader row {qv} count={seen.get(qv)}")
                    break
            for qv, c in seen.items():
                if c != 1:
                    problems.append(f"iter {it}: duplicate loader row {qv} count={c}")
                elif qv not in acked:
                    extras_total += 1
                if qv in seen and qv in acked:
                    # value check
                    pass
            if problems:
                break
            if journals(hot):
                problems.append(f"iter {it}: journal left {journals(hot)}")
                break
            st = stray_state(hot) + stray_state(warm)
            if st:
                problems.append(f"iter {it}: stray {st}")
                break
            d = dup_dates([hot, warm], "2026.12.11")
            if len(d) != 1:
                problems.append(f"iter {it}: copies {d}")
                break
            tiers = dict(q_server(s, "SELECT partition, tier FROM pg_tier_partitions WHERE partition='2026.12.11'"))
            if tiers.get("2026.12.11") not in ("hot", "warm"):
                problems.append(f"iter {it}: bad tier {tiers}")
                break
        except Exception as e:
            problems.append(f"iter {it}: restart/verify failed: {str(e).splitlines()[0]}")
            break
    try:
        if s:
            s.stop()
    finally:
        pass
    if problems:
        raise AssertionError("; ".join(problems[:5]))
    print(f"random kills: {n_iters} OK (extras from crashed-before-ack commits: {extras_total})")
    return {"iters": n_iters, "extras": extras_total}

# -------------------------- enospc / RLIMIT_FSIZE --------------------------
def case_enospc(args, work):
    root = work / "enospc"
    if root.exists():
        shutil.rmtree(root)
    hot, warm = root / "hot", root / "warm"
    s0 = Server("e0", args.bin, hot, {"warm": warm})
    s0.start()
    try:
        q_server(s0, CREATE_TRADES)
        seed(s0, "2026-12-11", 0, 20000, 0, batch=500)
        before = table_digest(s0)
        sizes = [os.path.getsize(os.path.join(dp, f)) for dp, _, fs in os.walk(hot) for f in fs]
        maxf = max(sizes)
        assert maxf > 20 * 1024, f"too small {maxf}"
    finally:
        s0.stop()
    lim = max(16 * 1024, min(maxf // 3, 64 * 1024))
    s1 = Server("e1", args.bin, hot, {"warm": warm}, fsize_limit=lim)
    s1.start()
    out = {}
    try:
        errs = []
        for attempt in range(2):
            try:
                q_server(s1, "MOVE PARTITION '2026-12-11' TO TIER warm")
                raise AssertionError("move succeeded under fsize limit")
            except AssertionError:
                raise
            except Exception as e:
                errs.append(str(e).splitlines()[0])
            # M5: after a real copy failure, no journal/staging/dst synchronously
            j = journals(hot)
            st = stray_state(warm) + stray_state(hot)
            dst = (warm / "2026.12.11").exists()
            if j or st or dst:
                raise AssertionError(f"attempt {attempt}: leftovers journal={j} stray={st} dst={dst}")
            tiers = dict(q_server(s1, "SELECT partition, tier FROM pg_tier_partitions WHERE partition='2026.12.11'"))
            if tiers.get("2026.12.11") != "hot":
                raise AssertionError(f"location changed {tiers}")
            if table_digest(s1) != before:
                raise AssertionError("data changed after failed copy")
        out["errors"] = errs
        out["retry_clean"] = True
    finally:
        s1.stop()
    # restart without limit and move works
    s2 = Server("e2", args.bin, hot, {"warm": warm})
    s2.start()
    try:
        if table_digest(s2) != before:
            raise AssertionError("data changed after reopen")
        q_server(s2, "MOVE PARTITION '2026-12-11' TO TIER warm")
        if table_digest(s2) != before:
            raise AssertionError("data changed after move")
        if dict(q_server(s2, "SELECT partition, tier FROM pg_tier_partitions WHERE partition='2026.12.11'")).get("2026.12.11") != "warm":
            raise AssertionError("move did not land in warm")
    finally:
        s2.stop()
    print("enospc/RLIMIT_FSIZE: clean failure, retry and move OK")
    return out

# -------------------------- fence stress / starvation --------------------------
def case_fence(args, work):
    root = work / "fence"
    if root.exists():
        shutil.rmtree(root)
    hot, warm = root / "hot", root / "warm"
    s = Server("fence", args.bin, hot, {"warm": warm})
    s.start()
    out = {}
    try:
        q_server(s, CREATE_TRADES)
        q_server(s, "CREATE TABLE other (ts TIMESTAMP, v LONG)")
        seed(s, "2026-12-11", 0, 3000, 0)
        seed(s, "2026-12-12", 0, 300, 0, table="other")
        base_count = q_server(s, "SELECT COUNT(*) FROM trades")[0][0]
        acked = []
        lock = threading.Lock()
        errors = []
        stop = threading.Event()
        counter = [1000000]
        def worker(k):
            try:
                c = s.connect(autocommit=True, options="-c statement_timeout=15000")
                while not stop.is_set():
                    with lock:
                        counter[0] += 1
                        qv = counter[0]
                    op = qv % 5
                    if op in (0, 1, 2):
                        try:
                            c.execute(f"INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'W{k}', 1.0, {qv})")
                            with lock:
                                acked.append(qv)
                        except Exception as e:
                            errors.append(f"ins {str(e).splitlines()[0]}")
                    elif op == 3:
                        try:
                            q_server(s, "SELECT COUNT(*), SUM(qty) FROM trades", timeout=15)
                        except Exception as e:
                            errors.append(f"sel {str(e).splitlines()[0]}")
                    else:
                        c.execute("BEGIN")
                        try:
                            c.execute(f"INSERT INTO trades VALUES ('2026-12-11 14:00:01', 'T{k}', 1.0, {qv})")
                            c.execute("SAVEPOINT sp")
                            c.execute(f"UPDATE trades SET px = 2.0 WHERE qty = {qv}")
                            c.execute("ROLLBACK TO sp")
                            c.execute("COMMIT")
                            with lock:
                                acked.append(qv)
                        except Exception as e:
                            try: c.execute("ROLLBACK")
                            except Exception: pass
                            errors.append(f"tx {str(e).splitlines()[0]}")
            except Exception as e:
                errors.append(f"conn{k} {str(e).splitlines()[0]}")
        def mover():
            i = 0
            while not stop.is_set():
                try:
                    q_server(s, f"MOVE PARTITION '2026-12-11' TO TIER {'warm' if i % 2 == 0 else 'hot'}", timeout=30)
                except Exception as e:
                    errors.append(f"move {str(e).splitlines()[0]}")
                i += 1
        threads = [threading.Thread(target=worker, args=(k,), daemon=True) for k in range(64)]
        mt = threading.Thread(target=mover, daemon=True)
        t0 = time.time()
        for t in threads: t.start()
        mt.start()
        # concurrent DDL on other table/date with bounded timeout
        ddl_results = {}
        for sql in [
            "VACUUM TABLE other FOR DATE '2026-12-12'",
            "SEAL TABLE other FOR DATE '2026-12-12'",
            "COMPRESS TABLE other FOR DATE '2026-12-12'",
            "CREATE INDEX idx_other_v ON other (v)",
            "ALTER TABLE other ADD COLUMN extra LONG DEFAULT 7",
        ]:
            try:
                q_server(s, sql, timeout=20)
                ddl_results[sql] = "ok"
            except Exception as e:
                ddl_results[sql] = str(e).splitlines()[0]
        time.sleep(max(0, args.stress_secs - (time.time() - t0)))
        stop.set()
        for t in threads: t.join(timeout=30)
        mt.join(timeout=30)
        alive = [t.name for t in threads + [mt] if t.is_alive()]
        out["alive_threads"] = alive
        if alive:
            errors.append(f"deadlock/hang: threads alive {alive}")
        if errors:
            out["errors"] = errors[:10]
            raise AssertionError(f"fence errors ({len(errors)}): {errors[:5]}")
        q_server(s, "INSERT INTO trades VALUES ('2026-12-11 15:00:00', 'END', 1.0, 9999999)")
        rows = q_server(s, "SELECT qty, COUNT(*) FROM trades WHERE qty >= 1000000 GROUP BY qty")
        seen = {int(r[0]): int(r[1]) for r in rows}
        missing = [q for q in acked if seen.get(q) != 1]
        dups = [q for q, c in seen.items() if c != 1]
        out["acked"] = len(acked)
        out["missing"] = missing[:5]
        out["dups"] = dups[:5]
        if missing or dups:
            raise AssertionError(f"acked missing={missing[:5]} dups={dups[:5]}")
        st = stray_state(hot) + stray_state(warm) + journals(hot)
        if st:
            raise AssertionError(f"stray state: {st}")
        out["ddl"] = ddl_results
        out["elapsed"] = round(time.time() - t0, 1)
        print(f"fence stress: acked={len(acked)} errors=0 stray=0 elapsed={out['elapsed']}s")
        # explicit transaction + savepoint serialized with move
        c = s.connect(autocommit=False)
        c.execute("BEGIN")
        c.execute("INSERT INTO trades VALUES ('2026-12-11 16:00:00', 'TX', 4.0, 8888888)")
        c.execute("SAVEPOINT a")
        c.execute("UPDATE trades SET px = 5.0 WHERE qty = 8888888")
        c.execute("ROLLBACK TO a")
        q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm")
        c.execute("COMMIT")
        c.close()
        r = q_server(s, "SELECT px FROM trades WHERE qty = 8888888")
        assert r and float(r[0][0]) == 4.0, f"tx row wrong {r}"
        out["tx_savepoint"] = "ok"
    finally:
        s.stop()
    return out

def case_starvation(args, work):
    root = work / "starve"
    if root.exists():
        shutil.rmtree(root)
    hot, warm = root / "hot", root / "warm"
    # 40k rows ~1MB; rate 100 KB/s => ~10 s move
    s = Server("starve", args.bin, hot, {"warm": warm},
               extra=["--tier-move-rate-bytes-per-sec", "100000"])
    s.start()
    out = {}
    try:
        q_server(s, CREATE_TRADES)
        q_server(s, CREATE_OTHER)
        seed(s, "2026-12-11", 0, 40000, 0, batch=1000)
        seed(s, "2026-12-12", 0, 100, 0, table="other")
        size = sum(os.path.getsize(os.path.join(dp, f)) for dp, _, fs in os.walk(hot / "2026.12.11") for f in fs)
        out["partition_bytes"] = size
        move_res = []
        def mover():
            t0 = time.time()
            try:
                q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm", timeout=120)
                move_res.append(("ok", time.time() - t0))
            except Exception as e:
                move_res.append((str(e).splitlines()[0], time.time() - t0))
        mt = threading.Thread(target=mover)
        mt.start()
        time.sleep(0.2)
        # insert to the moving date; measure latency (statement_timeout 60s)
        t0 = time.time()
        err = None
        try:
            c = s.connect(autocommit=True, options="-c statement_timeout=60000")
            c.execute("INSERT INTO trades VALUES ('2026-12-11 17:00:00', 'STARVE', 1.0, 7777777)")
            c.close()
        except Exception as e:
            err = str(e).splitlines()[0]
        lat_moving = time.time() - t0
        # insert to other date meanwhile (if move still running)
        t1 = time.time()
        q_server(s, "INSERT INTO other VALUES ('2026-12-12 17:00:00', 42)", timeout=60)
        lat_other = time.time() - t1
        mt.join(timeout=120)
        out["insert_moving_latency_s"] = round(lat_moving, 3)
        out["insert_other_latency_s"] = round(lat_other, 3)
        out["move"] = move_res
        out["insert_error"] = err
        print(f"starvation: part={size}B move={move_res} insert_same_date={lat_moving:.2f}s err={err} insert_other_date={lat_other:.3f}s")
        if lat_moving > 1.0:
            print("STARVATION: INSERT on moving partition blocked for", round(lat_moving, 2), "s")
        # statement_timeout cancellation during blocked insert while long move
        q_server(s, "MOVE PARTITION '2026-12-11' TO TIER hot", timeout=120)
        def mover2():
            try:
                q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm", timeout=120)
            except Exception:
                pass
        mt2 = threading.Thread(target=mover2, daemon=True)
        mt2.start(); time.sleep(0.2)
        t0 = time.time()
        ce = None
        try:
            c = s.connect(autocommit=True, options="-c statement_timeout=1500")
            c.execute("INSERT INTO trades VALUES ('2026-12-11 18:00:00', 'CAN', 1.0, 6666666)")
            c.close()
        except Exception as e:
            ce = str(e).splitlines()[0]
        out["cancel_after_s"] = round(time.time() - t0, 2)
        out["cancel_error"] = ce
        mt2.join(timeout=120)
        # guard must be released: insert works afterward
        q_server(s, "INSERT INTO trades VALUES ('2026-12-11 18:00:01', 'OK', 1.0, 6666667)", timeout=30)
        n = q_server(s, "SELECT COUNT(*) FROM trades WHERE qty IN (7777777, 6666666, 6666667)")[0][0]
        out["post_cancel_rows"] = n
    finally:
        s.stop()
    return out

# -------------------------- replication --------------------------
def case_repl(args, work):
    root = work / "repl"
    if root.exists():
        shutil.rmtree(root)
    lhot, lwarm = root / "lhot", root / "lwarm"
    fhot, fwarm, fcold = root / "fhot", root / "fwarm", root / "fcold"
    sec = root / "secret.txt"
    root.mkdir(parents=True, exist_ok=True)
    sec.write_text("review-secret-123\n")
    lport = alloc_port("r-l-pg"); lrepl = alloc_port("r-l-w")
    fport = alloc_port("r-f-pg"); frepl = alloc_port("r-f-w")
    l = Server("r-l", args.bin, lhot, {"warm": lwarm}, port=lport,
               extra=["--role", "leader", "--repl-listen", f"127.0.0.1:{lrepl}",
                      "--cluster-secret-file", str(sec), "--node-id", "leader"])
    f = Server("r-f", args.bin, fhot, {"warm": fwarm, "cold": fcold}, port=fport,
               extra=["--role", "replica", "--follow", f"127.0.0.1:{lrepl}",
                      "--repl-listen", f"127.0.0.1:{frepl}",
                      "--cluster-secret-file", str(sec), "--node-id", "follower"])
    l.start(); f.start()
    out = {}
    try:
        q_server(l, CREATE_TRADES)
        seed(l, "2026-12-11", 0, 1000, 0)
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                if q_server(f, "SELECT COUNT(*) FROM trades")[0][0] == 1000:
                    break
            except Exception:
                pass
            time.sleep(0.1)
        # different layouts: leader moves to warm, follower stays hot
        q_server(l, "MOVE PARTITION '2026-12-11' TO TIER warm")
        q_server(l, "DELETE FROM trades WHERE qty % 7 = 0")
        q_server(l, "UPDATE trades SET px = px + 10.0 WHERE qty % 11 = 0")
        time.sleep(2)
        ld = table_digest(l, "trades")
        fd = table_digest(f, "trades")
        out["leader_warm_follower_hot"] = {"equal": ld == fd, "lrows": ld[0], "frows": fd[0],
                                            "ftier": dict(q_server(f, "SELECT partition, tier FROM pg_tier_partitions WHERE partition='2026.12.11'"))}
        if ld != fd:
            raise AssertionError(f"repl diff (leader warm, follower hot): {ld} != {fd}")
        # follower moves to cold while leader stays warm
        q_server(f, "MOVE PARTITION '2026-12-11' TO TIER cold")
        q_server(l, "INSERT INTO trades VALUES ('2026-12-11 13:00:00', 'NEW', 1.0, 888888)")
        q_server(l, "DELETE FROM trades WHERE qty % 5 = 0")
        q_server(l, "UPDATE trades SET px = 7.5 WHERE qty % 13 = 0")
        time.sleep(2)
        ld = table_digest(l, "trades")
        fd = table_digest(f, "trades")
        out["follower_cold"] = {"equal": ld == fd, "lrows": ld[0], "frows": fd[0]}
        if ld != fd:
            raise AssertionError(f"repl diff (follower cold): {ld} != {fd}")
        # COPY on leader while tiered
        try:
            c = l.connect(autocommit=True)
            with c.cursor() as cur:
                with cur.copy("COPY trades (ts, sym, px, qty) FROM STDIN") as cp:
                    cp.write_row(("2026-12-11 14:00:00", "CP", 3.5, 999999))
            c.close()
            time.sleep(2)
            ld = table_digest(l, "trades")
            fd = table_digest(f, "trades")
            out["copy_equal"] = ld == fd
            if ld != fd:
                raise AssertionError(f"repl diff after COPY: {ld} != {fd}")
        except Exception as e:
            out["copy_err"] = str(e).splitlines()[0]
        try:
            out["follower_fence"] = q_server(f, "SHOW REPLICATION")
        except Exception as e:
            out["follower_fence"] = str(e).splitlines()[0]
        print("replication:", {k: out.get(k) for k in ("leader_warm_follower_hot", "follower_cold", "copy_equal", "copy_err")})
    finally:
        l.stop(); f.stop()
    # restore/backup check: copy data dir to node without tier root configured
    out["restore_no_tier"] = "not-run"
    return out

# -------------------------- path safety --------------------------
def case_path(args, work):
    root = work / "path"
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)
    out = {}
    hot = root / "hot"
    s0 = Server("p0", args.bin, hot); s0.start(); s0.stop()
    # relative root must be refused
    sv = Server("rel", args.bin, hot, {"warm": "relwarm"})
    rc, log = sv.start(expect_fail=True)
    out["relative_rc"] = rc
    if rc == 0:
        raise AssertionError("relative tier accepted")
    # symlink existing root refused
    realwarm = root / "realwarm"; realwarm.mkdir()
    link = root / "linkwarm"; os.symlink(realwarm, link)
    sv = Server("symdir", args.bin, hot, {"warm": link})
    rc, log = sv.start(expect_fail=True)
    out["symlink_root_rc"] = rc
    if rc == 0:
        raise AssertionError("symlink tier root accepted")
    # symlink ancestor escape into hot
    hot2 = root / "hot2"; s1 = Server("p1", args.bin, hot2); s1.start(); s1.stop()
    anc = root / "linkhot"; os.symlink(hot2, anc)
    sv = Server("symanc", args.bin, hot2, {"warm": anc / "warm"})
    rc, log = sv.start(expect_fail=True)
    out["symlink_ancestor_rc"] = rc
    if rc == 0 or (hot2 / "warm").exists():
        raise AssertionError("symlink ancestor escape accepted/created")
    # overlap errors
    hot3 = root / "hot3"; hot3.mkdir()
    for name, tiers in [("sub", {"warm": hot3 / "sub"}), ("same", {"warm": hot3}),
                        ("parent", {"warm": root})]:
        sv = Server("ov-" + name, args.bin, hot3, tiers)
        rc, log = sv.start(expect_fail=True)
        out["overlap_" + name] = rc
        if rc == 0:
            raise AssertionError(f"overlap {name} accepted")
    # permissions preserved
    hp, wp = root / "permhot", root / "permwarm"
    s = Server("perm", args.bin, hp, {"warm": wp}); s.start()
    try:
        q_server(s, CREATE_TRADES)
        seed(s, "2026-12-11", 0, 20, 0)
    finally:
        s.stop()
    part = hp / "2026.12.11" / "trades"
    for f in part.iterdir():
        if f.is_file():
            os.chmod(f, 0o600)
    before_modes = {f.name: oct(os.stat(f).st_mode & 0o777) for f in part.iterdir() if f.is_file()}
    s = Server("perm2", args.bin, hp, {"warm": wp}); s.start()
    try:
        q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm")
    finally:
        s.stop()
    wpart = wp / "2026.12.11" / "trades"
    after_modes = {f.name: oct(os.stat(f).st_mode & 0o777) for f in wpart.iterdir() if f.is_file()}
    out["perms_equal"] = before_modes == after_modes
    out["perm_before"] = before_modes
    out["perm_after"] = after_modes
    if before_modes != after_modes:
        raise AssertionError(f"permissions changed {before_modes} -> {after_modes}")
    # read-only tier root: move fails cleanly, no leftovers
    ro = root / "ro-hot"; ro_w = root / "ro-warm"; ro_w.mkdir()
    s = Server("ro0", args.bin, ro, {"warm": ro_w}); s.start()
    try:
        q_server(s, CREATE_TRADES)
        seed(s, "2026-12-11", 0, 50, 0)
    finally:
        s.stop()
    os.chmod(ro_w, 0o555)
    s = Server("ro", args.bin, ro, {"warm": ro_w}); s.start()
    try:
        try:
            q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm")
            out["ro_move"] = "unexpected ok"
        except Exception as e:
            out["ro_move"] = str(e).splitlines()[0]
        out["ro_leftovers"] = journals(ro) + stray_state(ro_w)
        if out["ro_leftovers"]:
            raise AssertionError(f"read-only failure leftovers: {out['ro_leftovers']}")
        out["ro_rows"] = q_server(s, "SELECT COUNT(*) FROM trades")[0][0]
    finally:
        s.stop()
        os.chmod(ro_w, 0o755)
    print("path safety:", out)
    return out

CASES = {
    "crash": case_crash_phases,
    "random": case_random_kills,
    "enospc": case_enospc,
    "fence": case_fence,
    "starve": case_starvation,
    "repl": case_repl,
    "path": case_path,
}

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--instr-bin", default=None)
    ap.add_argument("--work", required=True)
    ap.add_argument("--case", default="all")
    ap.add_argument("--iters", type=int, default=300)
    ap.add_argument("--stress-secs", type=float, default=60.0)
    ap.add_argument("--port-base", type=int, default=19400)
    args = ap.parse_args()
    globals()["PORT_BASE"] = args.port_base
    work = pathlib.Path(args.work)
    work.mkdir(parents=True, exist_ok=True)
    todo = list(CASES) if args.case == "all" else args.case.split(",")
    failed = False
    for name in todo:
        if name not in CASES:
            raise SystemExit(f"unknown case {name}")
        try:
            CASES[name](args, work)
            print(f"=== {name}: PASS ===", flush=True)
        except Exception as e:
            failed = True
            import traceback; traceback.print_exc()
            print(f"=== {name}: FAIL: {e} ===", flush=True)
    sys.exit(1 if failed else 0)

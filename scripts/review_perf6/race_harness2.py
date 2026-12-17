#!/usr/bin/env python3
"""Round-4 HIGH-1 race harness: concurrent unique-key writers.

Modes: standalone | manual | raft.  Each round uses a fresh table,
barrier-started workers mixing COPY / INSERT / ON CONFLICT / UPDATE of
key columns / SEAL+DDL, and a model oracle: the set of keys from
operations the server reported successful must equal the final table
contents, with zero duplicate keys.  A join watchdog turns a hang
(deadlock between commit serialisation and group/Raft gates) into a
recorded failure instead of an infinite wait.
"""
import subprocess, sys, os, time, threading, socket, io, traceback

import psycopg

BIN = os.environ["ESUYO_BIN"]
WORK = sys.argv[2]
MODE = sys.argv[1]
ROUNDS = int(os.environ.get("ROUNDS", "10"))
BASE_N = int(os.environ.get("N", "20000"))
PORTS = {
    "standalone": [19850],
    "manual": [19851, 19852, 19853, 19854],   # leader pg/repl, replica pg/repl
    "raft": [19861, 19862, 19863, 19864, 19865, 19866],  # pg1..3, raft1..3
}[MODE]


def wait_tcp(port, procs, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        for p in procs:
            if p.poll() is not None:
                raise RuntimeError(f"server exited rc={p.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} never came up")


def conn(port):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=postgres",
                           autocommit=True, connect_timeout=10)


def sqlstate(e):
    ds = getattr(e, "sqlstate", None) or getattr(getattr(e, "diag", None), "sqlstate", None)
    return ds or "?????"


class C:
    def __init__(self, port):
        self.c = conn(port)
        self.cur = self.c.cursor()

    def ex(self, q):
        """-> (ok, sqlstate_or_msg, rows_or_count)"""
        try:
            self.cur.execute(q)
            if self.cur.description:
                return ("ok", None, self.cur.fetchall())
            return ("ok", None, self.cur.rowcount)
        except Exception as e:
            return ("err", sqlstate(e), str(e)[:160])

    def q1(self, q):
        self.cur.execute(q)
        return self.cur.fetchall()

    def copy(self, table, text):
        try:
            bio = io.BytesIO(text.encode() if isinstance(text, str) else text)
            with self.cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
                while ch := bio.read(1 << 16):
                    cp.write(ch)
            return ("ok", None, None)
        except Exception as e:
            return ("err", sqlstate(e), str(e)[:200])

    def close(self):
        try: self.c.close()
        except Exception: pass


def start_servers(work=None):
    WORK = work or globals()["WORK"]
    os.makedirs(WORK, exist_ok=True)
    procs = []
    logs = []

    def spawn(args, name):
        log = open(os.path.join(WORK, name + ".log"), "ab")
        logs.append(log)
        p = subprocess.Popen(args, stdout=log, stderr=log)
        procs.append(p)
        return p

    if MODE == "standalone":
        p = spawn([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                   "--listen", f"127.0.0.1:{PORTS[0]}"], "standalone")
        wait_tcp(PORTS[0], procs)
        return procs, PORTS[0]

    sec = os.path.join(WORK, "secret.txt")
    open(sec, "wb").write(b"review-perf4-secret\n")

    if MODE == "manual":
        lp, lr, rp, rr = PORTS
        spawn([BIN, "--data-dir", os.path.join(WORK, "leader"), "--auth", "trust",
               "--listen", f"127.0.0.1:{lp}", "--role", "leader",
               "--repl-listen", f"127.0.0.1:{lr}", "--cluster-secret-file", sec,
               "--ack-mode", "replicas=1", "--ack-timeout-ms", "10000"], "leader")
        wait_tcp(lp, procs)
        spawn([BIN, "--data-dir", os.path.join(WORK, "replica"), "--auth", "trust",
               "--listen", f"127.0.0.1:{rp}", "--role", "replica",
               "--repl-listen", f"127.0.0.1:{rr}", "--cluster-secret-file", sec,
               "--follow", f"127.0.0.1:{lr}"], "replica")
        wait_tcp(rp, procs)
        time.sleep(2)
        return procs, lp

    # raft: 3 nodes, direct-to-leader writes
    pg, raft = PORTS[:3], PORTS[3:]
    for i in (0, 1, 2):
        args = [BIN, "--data-dir", os.path.join(WORK, f"node{i+1}"), "--auth", "trust",
                "--listen", f"127.0.0.1:{pg[i]}", "--raft-id", str(i + 1),
                "--raft-listen", f"127.0.0.1:{raft[i]}", "--cluster-secret-file", sec]
        for j in (0, 1, 2):
            args += ["--raft-peer", f"{j+1}=127.0.0.1:{pg[j]}@127.0.0.1:{raft[j]}"]
        spawn(args, f"node{i+1}")
        wait_tcp(pg[i], procs)
    # find leader
    t0 = time.time()
    while time.time() - t0 < 60:
        for i in (0, 1, 2):
            try:
                c = C(pg[i])
                st, ss, _ = c.ex("CREATE TABLE leader_probe (x LONG)")
                c.close()
                if st == "ok" or "already exists" in str(_):
                    # clean probe table attempt on followers errors differently; verify writable
                    c = C(pg[i]); st2, _, _ = c.ex("DROP TABLE IF EXISTS leader_probe"); c.close()
                    print(f"INFO raft leader candidate node{i+1} port={pg[i]}", flush=True)
                    return procs, pg[i]
            except Exception:
                time.sleep(0.3)
    raise RuntimeError("no raft leader found")


FAILS = []


def run_round(rnd, wport, sessions):
    kind = int(os.environ["ONLY_KIND"]) if "ONLY_KIND" in os.environ else rnd % 8
    print(f"INFO start round{rnd} kind={kind} sessions={sessions}", flush=True)
    n = BASE_N
    t = f"r{rnd}"
    m = C(wport)
    if kind == 1:  # keyed (PK) table
        ddl = [f"CREATE TABLE {t} (a LONG PRIMARY KEY, v LONG)"]
        uniq_col = "a"
    elif kind == 4:  # preloaded for UPDATE-key race
        ddl = [f"CREATE TABLE {t} (a LONG, v LONG)",
               f"CREATE UNIQUE INDEX uq_{t} ON {t} (a)"]
        uniq_col = "a"
    else:  # secondary UNIQUE index, unkeyed
        ddl = [f"CREATE TABLE {t} (a LONG, v LONG)",
               f"CREATE UNIQUE INDEX uq_{t} ON {t} (a)"]
        uniq_col = "a"
    for d in ddl:
        # Retry transient Raft write timeouts under shared-node load.
        for _attempt in range(8):
            st, ss, msg = m.ex(d)
            if st == "ok" or ss != "40001":
                break
            time.sleep(1)
        assert st == "ok", (d, ss, msg)
    expected = set()
    check_values = kind not in (3, 4)  # kind4 UPDATE moves key only; v legitimately stays
    src_base = 900000

    if kind == 4:
        m0 = 2000
        txt = "".join(f"{src_base+i},{src_base+i}\n" for i in range(m0))
        st, ss, msg = m.copy(t, txt)
        assert st == "ok", (ss, msg)
        expected = set(range(src_base, src_base + m0))

    text = "".join(f"{i},{i}\n" for i in range(n))
    barrier = threading.Barrier(sessions + (2 if kind == 5 else 0))
    lock = threading.Lock()
    results = {}

    def add_expected(keys):
        with lock:
            expected.update(keys)

    def worker(idx):
        c = C(wport)
        try:
            barrier.wait(timeout=30)
            if kind in (0, 6):
                results[idx] = c.copy(t, text)
                if results[idx][0] == "ok":
                    add_expected(range(n))
            elif kind == 1:  # keyed table: COPY is 0A000; race multi-row INSERTs
                bad = None
                for b0 in range(0, n, 2500):
                    vals = ",".join(f"({i},{i})" for i in range(b0, min(b0 + 2500, n)))
                    st, ss, msg = c.ex(f"INSERT INTO {t} VALUES {vals}")
                    if st != "ok":
                        bad = (st, ss, msg); break
                    add_expected(range(b0, min(b0 + 2500, n)))
                results[idx] = bad or ("ok", None, None)
            elif kind == 2:  # half COPY, half multi-row INSERT batches
                if idx % 2 == 0:
                    results[idx] = c.copy(t, text)
                    if results[idx][0] == "ok":
                        add_expected(range(n))
                else:
                    okall = True
                    st = ("ok", None, None)
                    for b0 in range(0, n, 5000):
                        vals = ",".join(f"({i},{i})" for i in range(b0, min(b0 + 5000, n)))
                        st, ss, msg = c.ex(f"INSERT INTO {t} VALUES {vals}")
                        if st != "ok":
                            okall = False
                            results[idx] = (st, ss, msg)
                            break
                        add_expected(range(b0, min(b0 + 5000, n)))
                    if okall:
                        results[idx] = ("ok", None, None)
            elif kind == 3:  # ON CONFLICT single-row, all sessions all keys (subset)
                sub = range(idx * 200, min(n, idx * 200 + 2000)) if n >= 2000 else range(n)
                mode_sql = "DO NOTHING" if idx % 2 == 0 else "DO UPDATE SET v = EXCLUDED.v"
                target = " (a)" if idx % 3 == 0 else ""
                bad = None
                added = set()
                for k in sub:
                    st, ss, msg = c.ex(f"INSERT INTO {t} VALUES ({k},{k}) ON CONFLICT{target} {mode_sql}")
                    if st != "ok":
                        bad = (st, ss, msg); break
                    added.add(k)
                results[idx] = bad or ("ok", None, None)
                add_expected(added)
            elif kind == 4:  # half COPY dst, half UPDATE src->dst
                results[idx] = (None, None, None)
                if idx % 2 == 0:
                    st = c.copy(t, text)
                    results[idx] = st
                    if st[0] == "ok":
                        add_expected(range(n))
                else:
                    w = idx // 2
                    moved = set()
                    bad = None
                    for j in range(w * 500, min(2000, w * 500 + 500)):
                        src = src_base + j
                        st, ss, msg = c.ex(f"UPDATE {t} SET a = {j} WHERE a = {src}")
                        if st != "ok":
                            bad = (st, ss, msg); break
                        # rowcount via cursor check done by caller effect below
                        moved.add((src, j))
                    results[idx] = bad or ("ok", None, None)
                    with lock:
                        for src, dst in moved:
                            if src in expected:
                                expected.discard(src); expected.add(dst)
            elif kind == 5:  # COPY race + SEAL/DDL thread(s) below
                results[idx] = c.copy(t, text)
                if results[idx][0] == "ok":
                    add_expected(range(n))
            elif kind == 7:  # explicit-tx COPY (standalone/manual/raft alike)
                c.c.autocommit = False
                try:
                    c.ex("BEGIN")
                    subs = "".join(f"{i},{i}\n" for i in range(idx * 1000, idx * 1000 + n // 2))
                    st = c.copy(t, subs)
                    if st[0] == "ok":
                        c.c.commit()
                        add_expected(range(idx * 1000, idx * 1000 + n // 2))
                        results[idx] = ("ok", None, None)
                    else:
                        c.c.rollback(); results[idx] = st
                except Exception as e:
                    try: c.c.rollback()
                    except Exception: pass
                    results[idx] = ("err", sqlstate(e), str(e)[:160])
                finally:
                    c.c.autocommit = True
        except Exception as e:
            results[idx] = ("exc", sqlstate(e), traceback.format_exc()[-400:])
        finally:
            c.close()

    def side_worker(name, sql):
        c = C(wport)
        try:
            barrier.wait(timeout=30)
            results[name] = c.ex(sql)
        except Exception as e:
            results[name] = ("exc", sqlstate(e), str(e)[:200])
        finally:
            c.close()

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(sessions)]
    if kind == 5:
        threads.append(threading.Thread(target=side_worker, args=("seal", f"SEAL TABLE {t}"), daemon=True))
        threads.append(threading.Thread(target=side_worker, args=("ddl", f"CREATE INDEX idx_{t}_v ON {t} (v)"), daemon=True))
    if kind == 7:
        # reuse sessions workers as tx workers; kinds handled above (sessions may be >2)
        pass
    for th in threads: th.start()
    deadline = time.time() + int(os.environ.get("JOIN_DEADLINE", "180"))
    for th in threads:
        th.join(timeout=max(1, deadline - time.time()))
    alive = [th for th in threads if th.is_alive()]
    if alive:
        import sys as _sys
        for tid, frame in _sys._current_frames().items():
            print(f"--- thread {tid} stack ---", flush=True)
            traceback.print_stack(frame)
        FAILS.append(f"round{rnd} kind={kind} DEADLOCK/HANG alive={len(alive)} results={results}")
        print(f"FAIL round{rnd} kind={kind} hang results={results}", flush=True)
        # Do NOT query the wedged server for the oracle: it would block
        # forever. Main loop restarts the cluster.
        try: m.c.close()
        except Exception: pass
        return False

    # oracle checks
    dups = m.q1(f"SELECT a, count(*) FROM {t} GROUP BY a HAVING count(*) > 1 LIMIT 5")
    rows = m.q1(f"SELECT a, v FROM {t}")
    got = {r[0]: r[1] for r in rows}
    ok = True
    if dups:
        ok = False; FAILS.append(f"round{rnd} kind={kind} DUPLICATES {dups}")
    if set(got) != expected:
        ok = False
        FAILS.append(f"round{rnd} kind={kind} ORACLE-MISMATCH got={len(got)} exp={len(expected)} "
                     f"missing={sorted(expected-set(got))[:5]} extra={sorted(set(got)-expected)[:5]} "
                     f"results={ {k: (v[0], v[1]) for k, v in results.items()} }")
    if check_values and set(got) == expected:
        badv = [(k, got[k]) for k in got if got[k] != k and not (kind == 4 and k >= src_base)]
        if badv:
            ok = False; FAILS.append(f"round{rnd} kind={kind} VALUE-MISMATCH {badv[:5]}")
    # index still enforced after the race
    if 0 in expected:
        st, ss, _ = m.ex(f"INSERT INTO {t} VALUES (0,123456)")
        if st != "err":
            ok = False; FAILS.append(f"round{rnd} kind={kind} POST-DUP-ACCEPTED")
    st, ss, _ = m.ex(f"INSERT INTO {t} VALUES (777777777,1)")
    if st != "ok":
        ok = False; FAILS.append(f"round{rnd} kind={kind} POST-FRESH-REJECTED ss={ss}")
    succ = sum(1 for v in results.values() if v and v[0] == "ok")
    print(f"INFO round{rnd} kind={kind} sessions={sessions} n={n} ok={ok} succ={succ}/{len(results)} "
          f"count={len(rows)} exp={len(expected)} "
          f"results={ {k: (v[0], v[1], str(v[2])[:80]) for k, v in results.items()} }", flush=True)
    if not ok:
        print(f"  FAIL-DETAIL results={results}", flush=True)
    m.close()
    return ok


def main():
    procs, wport = start_servers()
    print(f"INFO mode={MODE} write_port={wport} rounds={ROUNDS} n={BASE_N}", flush=True)
    passed = 0
    restarts = 0
    try:
        for rnd in range(ROUNDS):
            sessions = 24 if rnd % 6 == 5 else 8
            if MODE == "raft":
                sessions = 8 if rnd % 6 != 5 else 16
            nfail0 = len(FAILS)
            if run_round(rnd, wport, sessions):
                passed += 1
            if any("DEADLOCK" in f or "HANG" in f for f in FAILS[nfail0:]):
                # Deadlocked server is wedged for every later round:
                # record, restart the cluster, and keep collecting
                # rounds (the hang itself is the finding).
                restarts += 1
                print(f"INFO restarting servers after hang (restart {restarts})", flush=True)
                for p in procs:
                    p.terminate()
                for p in procs:
                    try: p.wait(timeout=10)
                    except Exception:
                        p.kill()
                        try: p.wait(timeout=10)
                        except Exception: pass
                # wait for the write port to be free, then restart on a
                # FRESH data dir (a wedged server may hold the old lock)
                for _ in range(50):
                    try:
                        with socket.create_connection(("127.0.0.1", PORTS[0]), timeout=1):
                            time.sleep(0.2); continue
                    except OSError:
                        break
                procs, wport = start_servers(WORK + f"-rs{restarts}")
                if restarts >= 12:
                    print("INFO restart budget exhausted", flush=True)
                    break
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try: p.wait(timeout=10)
            except Exception: p.kill()
    print(f"SUMMARY mode={MODE} rounds_passed={passed}/{ROUNDS} fails={len(FAILS)}", flush=True)
    for f in FAILS:
        print(f"FAILURE {f}", flush=True)
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Independent Raft commit-guard ordering probes (review/perf6).

Scenarios (env SCENARIO):
  a  : concurrent COPY vs INSERT of the same unique keys through the
       leader (expect one owner per key, zero dups, acked set exact)
  e  : kill -9 the leader during a stream of COPY/INSERT commits,
       then compare all three nodes row-for-row and vs the acked set
  f  : group-commit path: many parallel 2-table explicit tx COMMITs
  b  : concurrent DELETE/UPDATE vs COPY commit on the same rows
  c  : explicit-tx conflicting UPDATEs (txdml)
  d  : rollback/cancel racing a COPY commit of the same tx
All ports are loopback and inside 19850-19899.
"""
import os, sys, io, time, socket, subprocess, signal, threading, random
import psycopg

BIN = os.environ["ESUYO_BIN"]
WORK = sys.argv[1]
SC = os.environ.get("SCENARIO", "a")
ROUNDS = int(os.environ.get("ROUNDS", "30"))
N = int(os.environ.get("N", "4000"))
PG = [19894, 19895, 19896]
RP = [19897, 19898, 19899]

os.makedirs(WORK, exist_ok=True)
SECRET = os.path.join(WORK, "secret.txt")
with open(SECRET, "wb") as f:
    f.write(b"review-perf6-secret\n")


def conn(port, timeout=10):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=postgres",
                           autocommit=True, connect_timeout=timeout)


def ss(e):
    return getattr(e, "sqlstate", None) or "?????"


class C:
    def __init__(self, port):
        self.c = conn(port)
        self.cur = self.c.cursor()

    def ex(self, q):
        try:
            self.cur.execute(q)
            return ("ok", None, self.cur.fetchall() if self.cur.description else self.cur.rowcount)
        except Exception as e:
            return ("err", ss(e), str(e)[:180])

    def copy(self, table, text):
        try:
            bio = io.BytesIO(text.encode() if isinstance(text, str) else text)
            with self.cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
                while ch := bio.read(1 << 16):
                    cp.write(ch)
            return ("ok", None, None)
        except Exception as e:
            return ("err", ss(e), str(e)[:180])

    def q1(self, q):
        self.cur.execute(q)
        return self.cur.fetchall()

    def close(self):
        try:
            self.c.close()
        except Exception:
            pass


def start_node(i):
    args = [BIN, "--data-dir", os.path.join(WORK, f"node{i}"), "--auth", "trust",
            "--listen", f"127.0.0.1:{PG[i]}", "--raft-id", str(i + 1),
            "--raft-listen", f"127.0.0.1:{RP[i]}", "--cluster-secret-file", SECRET,
            "--raft-read-mode", "none"]
    for j in (0, 1, 2):
        args += ["--raft-peer", f"{j + 1}=127.0.0.1:{PG[j]}@127.0.0.1:{RP[j]}"]
    log = open(os.path.join(WORK, f"node{i}.log"), "ab")
    return subprocess.Popen(args, stdout=log, stderr=log)


def wait_tcp(port, timeout=90):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return True
        except OSError:
            time.sleep(0.15)
    return False


def find_leader(timeout=90):
    t0 = time.time()
    while time.time() - t0 < timeout:
        for i in (0, 1, 2):
            try:
                c = C(PG[i])
                st, _, _ = c.ex("CREATE TABLE leader_probe_rp (x LONG)")
                c.close()
                if st == "ok":
                    c = C(PG[i])
                    c.ex("DROP TABLE IF EXISTS leader_probe_rp")
                    c.close()
                    return i
            except Exception:
                pass
        time.sleep(0.3)
    raise RuntimeError("no leader")


def stop(procs):
    for p in procs:
        if p is not None and p.poll() is None:
            p.terminate()
    for p in procs:
        if p is not None:
            try:
                p.wait(timeout=10)
            except Exception:
                p.kill()
                try:
                    p.wait(timeout=10)
                except Exception:
                    pass


def converge(table, expected=None, timeout=120):
    """Wait until all three nodes report the same rows; optionally == expected."""
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        sets = []
        try:
            for i in (0, 1, 2):
                c = C(PG[i], timeout=5)
                rows = c.q1(f"SELECT a, v FROM {table}")
                c.close()
                sets.append([(r[0], r[1]) for r in rows])
        except Exception:
            time.sleep(0.4)
            continue
        same = all(sorted(s) == sorted(sets[0]) for s in sets[1:])
        exp_ok = expected is None or {x for x, _ in sets[0]} == set(expected)
        if same and exp_ok:
            return True, sets[0]
        last = (len(sets[0]), [len(s) for s in sets], exp_ok)
        time.sleep(0.4)
    return False, last


FAILS = []


def scenario_a(procs, leader):
    lp = PG[leader]
    for rnd in range(ROUNDS):
        t = f"a_r{rnd}"
        c = C(lp)
        for q in (f"DROP TABLE IF EXISTS {t}",
                  f"CREATE TABLE {t} (a LONG, v LONG)",
                  f"CREATE UNIQUE INDEX uq_{t} ON {t} (a)"):
            # Raft DDL can transiently return 40001 under shared-node
            # load; retry those only, not real SQL errors.
            for attempt in range(6):
                st, ssx, msg = c.ex(q)
                if st == "ok" or ssx != "40001":
                    break
                time.sleep(1)
            assert st == "ok", (q, ssx, msg)
        c.close()
        text = "".join(f"{i},{i}\n" for i in range(N))
        expected = set()
        lock = threading.Lock()
        results = {}
        barrier = threading.Barrier(8)

        def wr(idx):
            cc = C(lp)
            try:
                barrier.wait(timeout=40)
                if idx % 2 == 0:
                    results[idx] = cc.copy(t, text)
                    if results[idx][0] == "ok":
                        with lock:
                            expected.update(range(N))
                else:
                    ok = True
                    for b0 in range(0, N, 500):
                        vals = ",".join(f"({i},{i})" for i in range(b0, min(b0 + 500, N)))
                        st, ssx, msg = cc.ex(f"INSERT INTO {t} VALUES {vals}")
                        if st != "ok":
                            ok = False
                            results[idx] = (st, ssx, msg)
                            break
                        with lock:
                            expected.update(range(b0, min(b0 + 500, N)))
                    if ok:
                        results[idx] = ("ok", None, None)
            except Exception as e:
                results[idx] = ("exc", ss(e), str(e)[:120])
            finally:
                cc.close()

        ths = [threading.Thread(target=wr, args=(i,), daemon=True) for i in range(8)]
        for th in ths:
            th.start()
        deadline = time.time() + 150
        for th in ths:
            th.join(timeout=max(1, deadline - time.time()))
        alive = sum(1 for th in ths if th.is_alive())
        if alive:
            FAILS.append(f"a-r{rnd} HANG alive={alive}")
            print(f"a-r{rnd} HANG alive={alive}", flush=True)
            raise RuntimeError("a hang; cluster wedged")
        c = C(lp)
        dups = c.q1(f"SELECT a, count(*) FROM {t} GROUP BY a HAVING count(*)>1 LIMIT 3")
        rows = c.q1(f"SELECT a, v FROM {t}")
        c.close()
        got_keys = {r[0] for r in rows}
        badv = [r for r in rows if r[1] != r[0]]
        good = (not dups) and got_keys == expected and len(rows) == len(expected) and not badv
        if not good:
            FAILS.append(f"a-r{rnd} ORACLE dups={dups} got={len(got_keys)} exp={len(expected)} badv={len(badv)} "
                         f"results={ {k: v[:2] for k, v in results.items()} }")
        print(f"a-r{rnd} ok={good} rows={len(rows)} exp={len(expected)} "
              f"succ={sum(1 for v in results.values() if v[0]=='ok')}/8", flush=True)


def scenario_e(procs):
    """Kill -9 the leader mid-stream. Compare all nodes and acked set."""
    lp = find_leader()
    for rnd in range(ROUNDS):
        lp = find_leader()
        t = f"e_r{rnd}"
        c = C(PG[lp])
        c.ex(f"DROP TABLE IF EXISTS {t}")
        st, sx, msg = c.ex(f"CREATE TABLE {t} (a LONG, v LONG)")
        assert st == "ok", (sx, msg)
        c.close()
        acked = set()
        attempted = set()
        lock = threading.Lock()
        stop_flag = threading.Event()

        def worker(k):
            cc = C(PG[lp])
            try:
                for base in range(k * 1000, k * 1000 + 1000, 20):
                    if stop_flag.is_set():
                        break
                    keys = list(range(base, base + 20))
                    with lock:
                        attempted.update(keys)
                    if k % 3 == 0:
                        txt = "".join(f"{x},{x}\n" for x in keys)
                        st, _, _ = cc.copy(t, txt)
                    else:
                        vals = ",".join(f"({x},{x})" for x in keys)
                        st, _, _ = cc.ex(f"INSERT INTO {t} VALUES {vals}")
                    if st == "ok":
                        with lock:
                            acked.update(keys)
            except Exception:
                pass
            finally:
                cc.close()

        ths = [threading.Thread(target=worker, args=(k,), daemon=True) for k in range(8)]
        for th in ths:
            th.start()
        time.sleep(random.uniform(0.15, 0.7))
        leader_pid = procs[lp].pid
        procs[lp].send_signal(signal.SIGKILL)
        try:
            procs[lp].wait(timeout=15)
        except Exception:
            pass
        stop_flag.set()
        for th in ths:
            th.join(timeout=60)
        # elect a new leader and restart the killed node
        newlp = find_leader(timeout=120)
        procs[lp] = start_node(lp)
        wait_tcp(PG[lp], timeout=120)
        # A write may be committed just before the kill without its ack
        # reaching the client, so require acked ⊆ final (no acked row
        # missing) and no key outside the attempted set (no phantom).
        ok, sets = converge(t, expected=None, timeout=180)
        if not ok:
            FAILS.append(f"e-r{rnd} NODES-DIVERGED acked={len(acked)} state={str(sets)[:200]}")
        else:
            s = sets if isinstance(sets, list) else []
            allkeys = [x for x, _ in s]
            dup = len(allkeys) != len(set(allkeys))
            phantom = set(allkeys) - attempted
            missing = acked - set(allkeys)
            if dup or phantom or missing:
                FAILS.append(f"e-r{rnd} dup={dup} phantom={len(phantom)} missing={len(missing)}")
        print(f"e-r{rnd} ok={ok} acked={len(acked)} attempted={len(attempted)} "
              f"nodes_state={str(sets)[:100]}", flush=True)
        # keep the cluster; drop table at next round


def scenario_f(procs):
    lp = find_leader()
    for rnd in range(ROUNDS):
        t1, t2 = f"f1_r{rnd}", f"f2_r{rnd}"
        c = C(PG[lp])
        for q in (f"DROP TABLE IF EXISTS {t1}", f"DROP TABLE IF EXISTS {t2}",
                  f"CREATE TABLE {t1} (a LONG, v LONG)", f"CREATE TABLE {t2} (a LONG, v LONG)",
                  f"CREATE UNIQUE INDEX uq_{t1} ON {t1}(a)", f"CREATE UNIQUE INDEX uq_{t2} ON {t2}(a)"):
            st, sx, msg = c.ex(q)
            assert st == "ok", (q, sx, msg)
        c.close()
        results = {}
        barrier = threading.Barrier(16)

        def tx(k):
            cc = C(PG[lp])
            try:
                cc.c.autocommit = False
                barrier.wait(timeout=40)
                cc.ex("BEGIN")
                txt1 = "".join(f"{k*100+i},{k}\n" for i in range(20))
                txt2 = "".join(f"{k*100+i},{k}\n" for i in range(20))
                s1 = cc.copy(t1, txt1)
                s2 = cc.copy(t2, txt2)
                if s1[0] == "ok" and s2[0] == "ok":
                    cc.c.commit()
                    results[k] = ("ok", None)
                else:
                    cc.c.rollback()
                    results[k] = (s1[0], s2[0])
            except Exception as e:
                try:
                    cc.c.rollback()
                except Exception:
                    pass
                results[k] = ("exc", ss(e))
            finally:
                cc.c.autocommit = True
                cc.close()

        ths = [threading.Thread(target=tx, args=(k,), daemon=True) for k in range(16)]
        for th in ths:
            th.start()
        dl = time.time() + 180
        for th in ths:
            th.join(timeout=max(1, dl - time.time()))
        alive = sum(1 for th in ths if th.is_alive())
        if alive:
            FAILS.append(f"f-r{rnd} HANG alive={alive}")
            raise RuntimeError("f hang")
        ok, sets = converge(t1, timeout=120)
        ok2, sets2 = converge(t2, timeout=120)
        succ = sum(1 for v in results.values() if v[0] == "ok")
        n1 = len(sets[0]) if ok and isinstance(sets, list) and sets else -1
        n2 = len(sets2[0]) if ok2 and isinstance(sets2, list) and sets2 else -1
        good = ok and ok2 and n1 == succ * 20 and n2 == succ * 20
        if not good:
            FAILS.append(f"f-r{rnd} ORACLE succ={succ} rows1={n1} rows2={n2}")
        print(f"f-r{rnd} ok={good} succ={succ}/16 rows={n1}/{n2}", flush=True)


def scenario_bcd(procs):
    lp = find_leader()
    for rnd in range(ROUNDS):
        t = f"b_r{rnd}"
        c = C(PG[lp])
        c.ex(f"DROP TABLE IF EXISTS {t}")
        st, sx, msg = c.ex(f"CREATE TABLE {t} (a LONG, v LONG)")
        assert st == "ok", (sx, msg)
        c.ex(f"CREATE UNIQUE INDEX uq_{t} ON {t}(a)")
        c.ex(f"INSERT INTO {t} SELECT i, i FROM generate_series(0,999) g(i)") if False else None
        vals = ",".join(f"({i},{i})" for i in range(1000))
        c.ex(f"INSERT INTO {t} VALUES {vals}")
        c.close()
        results = {}
        barrier = threading.Barrier(3)

        def w(k):
            cc = C(PG[lp])
            try:
                barrier.wait(timeout=40)
                if k == 0:
                    results[k] = cc.copy(t, "".join(f"{1000+i},{i}\n" for i in range(2000)))
                elif k == 1:
                    results[k] = cc.ex(f"DELETE FROM {t} WHERE a < 500")
                else:
                    results[k] = cc.ex(f"UPDATE {t} SET a = a + 100000 WHERE a < 500")
            except Exception as e:
                results[k] = ("exc", ss(e), str(e)[:120])
            finally:
                cc.close()

        ths = [threading.Thread(target=w, args=(k,), daemon=True) for k in range(3)]
        for th in ths:
            th.start()
        dl = time.time() + 150
        for th in ths:
            th.join(timeout=max(1, dl - time.time()))
        if any(th.is_alive() for th in ths):
            FAILS.append(f"b-r{rnd} HANG")
            raise RuntimeError("b hang")
        ok, sets = converge(t, timeout=120)
        c = C(PG[lp])
        dups = c.q1(f"SELECT a,count(*) FROM {t} GROUP BY a HAVING count(*)>1 LIMIT 3")
        c.close()
        if not ok or dups:
            FAILS.append(f"b-r{rnd} BAD ok={ok} dups={dups} results={results}")
        print(f"b-r{rnd} ok={ok and not dups} rows={len(sets)} results={ {k: v[:2] for k,v in results.items()} }", flush=True)

    # (c) explicit tx conflicting UPDATEs
    t = "c_tx_conflict"
    c = C(PG[lp])
    c.ex(f"DROP TABLE IF EXISTS {t}")
    c.ex(f"CREATE TABLE {t} (a LONG, v LONG)")
    vals = ",".join(f"({i},0)" for i in range(100))
    c.ex(f"INSERT INTO {t} VALUES {vals}")
    c.close()
    results = {}
    barrier = threading.Barrier(8)

    def u(k):
        cc = C(PG[lp])
        try:
            cc.c.autocommit = False
            barrier.wait(timeout=40)
            cc.ex("BEGIN")
            st, _, _ = cc.ex(f"UPDATE {t} SET v = {k+1} WHERE a >= {k*10} AND a < {(k+1)*10}")
            cc.c.commit()
            results[k] = st
        except Exception as e:
            try:
                cc.c.rollback()
            except Exception:
                pass
            results[k] = ss(e)
        finally:
            cc.c.autocommit = True
            cc.close()

    ths = [threading.Thread(target=u, args=(k,), daemon=True) for k in range(8)]
    for th in ths:
        th.start()
    dl = time.time() + 150
    for th in ths:
        th.join(timeout=max(1, dl - time.time()))
    alive = sum(1 for th in ths if th.is_alive())
    c = C(PG[lp])
    rows = c.q1(f"SELECT a,v FROM {t} ORDER BY a")
    c.close()
    good = (alive == 0 and len(rows) == 100 and all(1 <= v <= 8 for _, v in rows))
    if not good:
        FAILS.append(f"c-tx alive={alive} rows={len(rows)} results={results}")
    print(f"c-tx ok={good} rows={len(rows)} results={results}", flush=True)

    # (d) rollback/cancel racing a COPY commit
    for rnd in range(min(ROUNDS, 10)):
        t = f"d_r{rnd}"
        c = C(PG[lp])
        c.ex(f"DROP TABLE IF EXISTS {t}")
        c.ex(f"CREATE TABLE {t} (a LONG, v LONG)")
        c.ex(f"CREATE UNIQUE INDEX uq_{t} ON {t}(a)")
        c.close()
        victim = {}

        def copier():
            cc = C(PG[lp])
            try:
                cc.c.autocommit = False
                cc.ex("BEGIN")
                victim["pid"] = cc.q1("SELECT pg_backend_pid()")[0][0]
                victim["copy"] = cc.copy(t, "".join(f"{i},{i}\n" for i in range(3000)))
                time.sleep(0.05)
                victim["commit"] = cc.ex("COMMIT")
            except Exception as e:
                victim["exc"] = ss(e)
                try:
                    cc.c.rollback()
                except Exception:
                    pass
            finally:
                cc.c.autocommit = True
                cc.close()

        th = threading.Thread(target=copier, daemon=True)
        th.start()
        time.sleep(0.02)
        cc = C(PG[lp])
        cancel = cc.ex(f"SELECT pg_cancel_backend({victim.get('pid', 0)})")
        cc.close()
        th.join(timeout=120)
        c = C(PG[lp])
        cnt = c.q1(f"SELECT count(*) FROM {t}")[0][0]
        c.close()
        good = cnt in (0, 3000)
        if not good:
            FAILS.append(f"d-r{rnd} PARTIAL count={cnt} victim={victim} cancel={cancel}")
        print(f"d-r{rnd} ok={good} count={cnt} victim={str(victim)[:160]} cancel={cancel[0]}", flush=True)


def main():
    procs = [start_node(i) for i in (0, 1, 2)]
    try:
        for p in procs:
            pass
        assert all(wait_tcp(PG[i]) for i in (0, 1, 2)), "node port never came up"
        leader = find_leader()
        print(f"SCENARIO={SC} leader=node{leader+1} rounds={ROUNDS} n={N}", flush=True)
        if SC == "a":
            scenario_a(procs, leader)
        elif SC == "e":
            scenario_e(procs)
        elif SC == "f":
            scenario_f(procs)
        elif SC in ("b", "c", "d", "bcd"):
            scenario_bcd(procs)
        else:
            raise SystemExit("unknown scenario")
    finally:
        stop(procs)
    print(f"SUMMARY SC={SC} fails={len(FAILS)}", flush=True)
    for f in FAILS:
        print(f"FAILURE {f}", flush=True)
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())

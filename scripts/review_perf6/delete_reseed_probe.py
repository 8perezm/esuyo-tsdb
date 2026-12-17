#!/usr/bin/env python3
"""DELETE-all + reseed of 100k keys with 8 concurrent INSERT/COPY writers.

Checks (a) no false 23505 on fresh keys after delete/reseed, (b) no
missed true 23505 on a real duplicate, (c) server restart mid-cycle and
index comparison against a freshly rebuilt index.
"""
import os, sys, io, time, socket, subprocess, threading
import psycopg

BIN = os.environ["ESUYO_BIN"]
WORK = sys.argv[1]
PORT = 19880
KEYS = int(os.environ.get("KEYS", "100000"))
ROUNDS = int(os.environ.get("ROUNDS", "10"))
os.makedirs(WORK, exist_ok=True)
log = open(os.path.join(WORK, "srv.log"), "ab")
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}"], stdout=log, stderr=log)


def conn():
    for _ in range(400):
        try:
            return psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres",
                                   autocommit=True, connect_timeout=10)
        except Exception:
            time.sleep(0.15)
    raise RuntimeError("connect failed")


def ex(cur, q):
    try:
        cur.execute(q)
        return ("ok", None, cur.fetchall() if cur.description else cur.rowcount)
    except Exception as e:
        return ("err", getattr(e, "sqlstate", None), str(e)[:180])


def copy(cur, table, text):
    try:
        bio = io.BytesIO(text.encode())
        with cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
            while ch := bio.read(1 << 20):
                cp.write(ch)
        return ("ok", None, None)
    except Exception as e:
        return ("err", getattr(e, "sqlstate", None), str(e)[:180])


fails = []
try:
    c = conn()
    cur = c.cursor()
    ex(cur, "DROP TABLE IF EXISTS tu")
    ex(cur, "DROP TABLE IF EXISTS tk")
    st, ss, msg = ex(cur, "CREATE TABLE tu (a LONG, v LONG)")
    assert st == "ok", (ss, msg)
    st, ss, msg = ex(cur, "CREATE UNIQUE INDEX uq_tu ON tu (a)")
    assert st == "ok", (ss, msg)
    st, ss, msg = ex(cur, "CREATE TABLE tk (id LONG PRIMARY KEY, a LONG, v LONG)")
    assert st == "ok", (ss, msg)
    st, ss, msg = ex(cur, "CREATE UNIQUE INDEX uq_tk ON tk (a)")
    assert st == "ok", (ss, msg)
    c.close()

    for rnd in range(ROUNDS):
        c = conn(); cur = c.cursor()
        ex(cur, "DELETE FROM tu")
        ex(cur, "DELETE FROM tk")
        base = 1_000_000 + rnd * KEYS
        results = {}
        barrier = threading.Barrier(8)

        def w(k):
            cc = conn(); cu = cc.cursor()
            try:
                barrier.wait(timeout=60)
                lo = base + k * (KEYS // 8)
                hi = lo + KEYS // 8
                if k < 4:
                    txt = "".join(f"{x},{x}\n" for x in range(lo, hi))
                    results[("u", k)] = copy(cu, "tu", txt)
                    txt2 = "".join(f"{x},{x},{x}\n" for x in range(lo, hi))
                    results[("k", k)] = copy(cu, "tk", txt2)  # expected 0A000 (keyed)
                else:
                    ok = True
                    for b0 in range(lo, hi, 2000):
                        vals = ",".join(f"({x},{x})" for x in range(b0, min(b0 + 2000, hi)))
                        st, ss, msg = ex(cu, f"INSERT INTO tu VALUES {vals}")
                        if st != "ok":
                            ok = False; results[("u", k)] = (st, ss, msg); break
                        vals2 = ",".join(f"({x},{x},{x})" for x in range(b0, min(b0 + 2000, hi)))
                        st2, ss2, msg2 = ex(cu, f"INSERT INTO tk VALUES {vals2}")
                        if st2 != "ok":
                            ok = False; results[("k", k)] = (st2, ss2, msg2); break
                    if ok:
                        results[("u", k)] = ("ok", None)
                        results[("k", k)] = ("ok", None)
            except Exception as e:
                results[("u", k)] = ("exc", getattr(e, "sqlstate", None), str(e)[:120])
            finally:
                cc.close()

        ths = [threading.Thread(target=w, args=(k,), daemon=True) for k in range(8)]
        for th in ths: th.start()
        dl = time.time() + 300
        for th in ths: th.join(timeout=max(1, dl - time.time()))
        alive = sum(1 for th in ths if th.is_alive())
        cnt = cur.execute("SELECT count(*) FROM tu").fetchone()[0]
        cntk = cur.execute("SELECT count(*) FROM tk").fetchone()[0]
        # fresh key must be accepted, a real duplicate must fail 23505
        fresh = ex(cur, f"INSERT INTO tu VALUES ({base + KEYS + 7},1)")
        dup = ex(cur, f"INSERT INTO tu VALUES ({base},{base})")
        # tk is keyed: COPY is loudly unsupported, so only the 4 INSERT
        # clients (k>=4) contribute there.
        good = (alive == 0 and cnt == KEYS and cntk == KEYS // 2 and fresh[0] == "ok"
                and dup[0] == "err" and dup[1] == "23505")
        # COPY into keyed table is expected to be refused loudly
        keyed_copy_expected = all(v[1] == "0A000" for key, v in results.items() if key[0] == "k")
        if not good:
            fails.append(f"r{rnd} alive={alive} cnt={cnt}/{cntk} fresh={fresh[:2]} dup={dup[:2]}")
        print(f"dr-r{rnd} ok={good} count={cnt}/{cntk} fresh={fresh[0]} dup={dup[1]} "
              f"keyed_copy_0A000={keyed_copy_expected}", flush=True)
        c.close()
        if rnd == ROUNDS // 2:
            # restart mid-cycle, then compare index probes to a rebuilt index
            srv.terminate()
            try: srv.wait(timeout=15)
            except Exception: srv.kill()
            srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                                    "--listen", f"127.0.0.1:{PORT}"], stdout=log, stderr=log)
            c = conn(); cur = c.cursor(); time.sleep(0.5)
            cnt2 = cur.execute("SELECT count(*) FROM tu").fetchone()[0]
            def probe(fresh_key):
                f1 = ex(cur, f"INSERT INTO tu VALUES ({fresh_key},1)")
                d1 = ex(cur, f"INSERT INTO tu VALUES ({base + 1},{base + 1})")
                return f1[:2], d1[:2]
            # Each probe inserts its fresh key, so use different keys;
            # expect the fresh key accepted and the real dup rejected.
            before = probe(base + KEYS + 9)
            ex(cur, "DROP INDEX uq_tu")
            ex(cur, "CREATE UNIQUE INDEX uq_tu ON tu (a)")
            after = probe(base + KEYS + 19)
            print(f"dr-restart cnt={cnt2}/{cnt+1} index_before={before} index_rebuilt={after}", flush=True)
            if cnt2 != cnt + 1 or before[0][0] != "ok" or after[0][0] != "ok" \
                    or before[1][1] != "23505" or after[1][1] != "23505":
                fails.append(f"restart-index cnt={cnt2}/{cnt} before={before} after={after}")
            c.close()
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()

print(f"SUMMARY delete-reseed fails={len(fails)}", flush=True)
for f in fails:
    print(f"FAILURE {f}", flush=True)
sys.exit(1 if fails else 0)

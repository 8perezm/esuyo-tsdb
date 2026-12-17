#!/usr/bin/env python3
"""500+ online SQL backups under nasty churn (INSERT/UPDATE/DELETE/SEAL/
DROP+CREATE/ALTER ADD COLUMN). Counts false refusals and silent corrupt
ships. Allows an env override CHURN_ROUNDS (default 500).
"""
import json
import os
import re
import shutil
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rb5_util as U  # noqa: E402
from rb5_util import rb, Server, cli_verify, report  # noqa: E402

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup5-run/churn")
ROUNDS = int(os.environ.get("CHURN_ROUNDS", "500"))
os.makedirs(ROOT, exist_ok=True)
rb.ROOT = ROOT


def main():
    work = os.path.join(ROOT, "work")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    rb.ROOT = work
    s = Server("churn5", data_dir=os.path.join(work, "data")).start()
    stop = threading.Event()
    errs = []
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute(rb.CREATE_T)
        for i in range(100):
            rb.ins_t(cur, i)
        cur.execute("SEAL TABLE t")
        cur.execute("CREATE TABLE u (id LONG, v LONG)")
        for i in range(50):
            cur.execute("INSERT INTO u VALUES (%s, %s)", (i, i))
        cur.execute("CREATE TABLE w (id LONG, sym SYMBOL, v LONG) CLUSTER BY (sym)")
        for i in range(50):
            cur.execute("INSERT INTO w VALUES (%s, %s, %s)", (i, f"S{i % 3}", i))
        c.close()

        def writer(wid):
            try:
                cc = s.conn(); cu = cc.cursor()
                n = 900_000 + wid * 100_000
                while not stop.is_set():
                    for op in (
                        lambda: rb.ins_t(cu, n),
                        lambda: cu.execute("UPDATE t SET qty = qty + 1 WHERE sym = 'S1'"),
                        lambda: cu.execute("DELETE FROM t WHERE qty = %s", (n,)),
                        lambda: cu.execute("INSERT INTO u VALUES (%s, %s)", (n, n)),
                        lambda: cu.execute("DELETE FROM u WHERE id = %s", (n - 1,)),
                        lambda: cu.execute("INSERT INTO w VALUES (%s, %s, %s)",
                                           (n, f"S{n % 3}", n)),
                        lambda: cu.execute("DELETE FROM w WHERE id = %s", (n - 2,)),
                    ):
                        try:
                            op()
                        except Exception:
                            pass  # transient under SEAL churn; verdicts are the signal
                    n += 1
            except Exception as e:
                if not stop.is_set():
                    errs.append(f"w{wid}: {str(e)[:120]}")

        def churner():
            try:
                cc = s.conn(); cu = cc.cursor()
                n = 0
                while not stop.is_set():
                    try:
                        cu.execute("SEAL TABLE w")
                    except Exception:
                        pass
                    try:
                        cu.execute("CREATE TABLE scratch (id LONG, v LONG)")
                        cu.execute("INSERT INTO scratch VALUES (%s, %s)", (n, n))
                        cu.execute("DROP TABLE scratch")
                    except Exception:
                        pass
                    try:
                        cu.execute("ALTER TABLE u ADD COLUMN extra LONG")
                    except Exception:
                        pass  # duplicate column once added: expected
                    n += 1
                    time.sleep(0.02)
            except Exception as e:
                if not stop.is_set():
                    errs.append(f"churner: {str(e)[:120]}")

        threads = [threading.Thread(target=writer, args=(i,), daemon=True) for i in range(2)]
        threads.append(threading.Thread(target=churner, daemon=True))
        for t in threads:
            t.start()
        time.sleep(0.5)
        import psycopg
        bc = psycopg.connect(host="127.0.0.1", port=s.port, user="esuyo", dbname="esuyo",
                             autocommit=True, connect_timeout=10)
        bcur = bc.cursor()
        fails = []
        t0 = time.time()
        for i in range(ROUNDS):
            dest = os.path.join(work, f"bk-{i}")
            try:
                bcur.execute(f"BACKUP TO '{dest}'")
                bcur.fetchall()
            except Exception as e:
                if len(fails) < 8:
                    fails.append(f"refuse i={i}: {str(e)[:240]}")
                shutil.rmtree(dest, ignore_errors=True)
                continue
            if i % 10 == 0:
                vok, vout = cli_verify(dest, deep=True)
                if not vok:
                    if len(fails) < 8:
                        fails.append(f"verify i={i}: {vout[-200:]}")
            shutil.rmtree(dest, ignore_errors=True)
        dur = time.time() - t0
        stop.set()
        for t in threads:
            t.join(timeout=5)
        log = s.read_log()
        badlog = [ln for ln in log.splitlines()
                  if "online backup source check" in ln
                  and re.search(r"corrupt_files=[1-9]", ln)]
        alive = s.alive()
        good = not fails and not badlog and not errs and alive
        report("churn", "nasty-500", "PASS" if good else "FAIL",
               json.dumps({"rounds": ROUNDS, "dur": round(dur, 1), "fails": fails,
                           "errs": errs[:3], "corrupt_lines": badlog[:3],
                           "alive": alive}, default=str))
        return 0 if good else 1
    finally:
        stop.set()
        try:
            s.stop()
        except Exception:
            pass
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())

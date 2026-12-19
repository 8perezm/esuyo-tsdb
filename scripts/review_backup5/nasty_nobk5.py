#!/usr/bin/env python3
"""Same DDL churn as stress_nasty.py but with NO backups: isolates whether
apply-state poisoning needs the backup/snapshot path."""
import os
import shutil
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rb5_util as U  # noqa: E402
from rb5_util import rb, Server, report  # noqa: E402

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup5-run/nobk")


def main():
    work = os.path.join(ROOT, "work")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    rb.ROOT = work
    s = Server("nobk5", data_dir=os.path.join(work, "data")).start()
    stop = threading.Event()
    errs = []
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute("CREATE TABLE w (id LONG, sym SYMBOL, v LONG) CLUSTER BY (sym)")
        for i in range(50):
            cur.execute("INSERT INTO w VALUES (%s, %s, %s)", (i, f"S{i % 3}", i))
        c.close()

        def sealer():
            try:
                cc = s.conn(); cu = cc.cursor(); n = 0
                while not stop.is_set():
                    try:
                        cu.execute("SEAL TABLE w")
                        cu.execute("CREATE TABLE scratch (id LONG, v LONG)")
                        cu.execute("INSERT INTO scratch VALUES (%s, %s)", (n, n))
                        cu.execute("DROP TABLE scratch")
                    except Exception as e:
                        errs.append(str(e)[:160])
                    n += 1
                    time.sleep(0.02)
            except Exception as e:
                errs.append("sealer: " + str(e)[:160])

        t = threading.Thread(target=sealer, daemon=True); t.start()
        time.sleep(20)
        stop.set(); t.join(timeout=5)
        log = s.read_log()
        poisoned = "apply state poisoned" in log or "apply state poisoned" in " ".join(errs)
        report("nobk", "ddl-churn", "PASS" if not poisoned else "FAIL",
               f"errors={len(errs)} first={errs[:2]} poisoned={poisoned} alive={s.alive()}")
    finally:
        stop.set()
        try:
            s.stop()
        except Exception:
            pass
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()

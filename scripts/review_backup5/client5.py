#!/usr/bin/env python3
"""Real-client compatibility for BACKUP's 6th result column:
psycopg cursor.description and JDBC getString(6) by position.
"""
import glob
import json
import os
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import corrupt5 as C  # noqa: E402
import rb5_util as U  # noqa: E402
from rb5_util import rb, Server, report  # noqa: E402

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup5-run/client")
JDBC = os.path.expanduser("~/bench/tools/postgresql-42.7.4.jar")


def main():
    work = os.path.join(ROOT, "work")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    rb.ROOT = work
    pristine = C.build_pristine()
    data = os.path.join(work, "data")
    C.copy_tree(pristine, data)
    s = Server("client5", data_dir=data).start()
    try:
        p = C.find_col(data, "qty", "1970.01.01/t")
        C.mutate_flip(p)
        dest = os.path.join(work, "bk")
        # psycopg: column names and positional values.
        c = s.conn(); cur = c.cursor()
        cur.execute(f"BACKUP TO '{dest}' ALLOW CORRUPT")
        names = [d.name for d in cur.description]
        row = cur.fetchall()[0]
        c.close()
        pg = {"names": names, "row": [str(v)[:180] for v in row]}
        ok_pg = (len(names) == 6 and names[-1] == "source_corrupt"
                 and "source_corrupt:" in str(row[-1])
                 and os.path.basename(p) in str(row[-1]))
        report("client", "psycopg-6col", "PASS" if ok_pg else "FAIL", json.dumps(pg))
        # JDBC fetch by position.
        javac = subprocess.run(["javac", "-cp", JDBC, os.path.join(HERE, "JdbcBackup5.java")],
                               capture_output=True, text=True, cwd=HERE, timeout=120)
        if javac.returncode != 0:
            report("client", "jdbc-6col", "FAIL", f"javac: {javac.stderr[-300:]}")
        else:
            dest2 = os.path.join(work, "bk2")
            jp = subprocess.run(
                ["java", "-cp", HERE + os.pathsep + JDBC, "JdbcBackup5", str(s.port),
                 f"BACKUP TO '{dest2}' ALLOW CORRUPT"],
                capture_output=True, text=True, cwd=HERE, timeout=180)
            out = jp.stdout + jp.stderr
            ok_j = ("JDBC_COLS=6" in out and "name6=source_corrupt" in out
                    and "c6=source_corrupt:" in out and os.path.basename(p) in out)
            report("client", "jdbc-6col", "PASS" if ok_j else "FAIL",
                   json.dumps({"rc": jp.returncode, "out": out[-700:]}))
    except Exception as e:
        report("client", "case", "FAIL", repr(e))
    finally:
        try:
            s.stop()
        except Exception:
            pass
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()

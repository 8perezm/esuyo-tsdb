"""Leader+replica manual replication: explicit-tx/autocommit DDL races and follower state."""
import os
import signal
import subprocess
import sys
import time
import traceback

sys.path.insert(0, os.path.dirname(__file__))
from rn3 import conn, sql, code, Raw  # noqa

LEADER_PORT = 19831
LEADER_REPL = 19832
REPLICA_PORT = 19833
REPLICA_REPL = 19834
SERVER = os.path.expanduser("~/bench/wt-review-notify3-srv/target/release/esuyo-server")
WORK = os.path.expanduser("~/bench/wt-review-notify3-srv/run/rep")


def err_of(fn):
    try:
        fn()
        return None
    except Exception as e:
        return code(e) or str(e).splitlines()[0][:120]


def wait_port(port, timeout=15):
    end = time.time() + timeout
    while time.time() < end:
        try:
            c = conn(port)
            c.close()
            return True
        except Exception:
            time.sleep(0.1)
    return False


def main():
    os.makedirs(WORK, exist_ok=True)
    secret = os.path.join(WORK, "secret")
    with open(secret, "w") as f:
        f.write("rn3-rep-secret-91a2b3c4\n")
    procs = []

    def spawn(args, log):
        f = open(log, "ab")
        p = subprocess.Popen(args, stdout=f, stderr=subprocess.STDOUT,
                             stdin=subprocess.DEVNULL)
        procs.append((p, log))
        return p

    try:
        spawn([SERVER, "--data-dir", os.path.join(WORK, "leader"),
               "--listen", f"127.0.0.1:{LEADER_PORT}", "--auth", "trust",
               "--role", "leader", "--repl-listen", f"127.0.0.1:{LEADER_REPL}",
               "--cluster-secret-file", secret, "--max-connections", "100"],
              os.path.join(WORK, "leader.log"))
        if not wait_port(LEADER_PORT):
            raise RuntimeError("leader did not listen")
        spawn([SERVER, "--data-dir", os.path.join(WORK, "replica"),
               "--listen", f"127.0.0.1:{REPLICA_PORT}", "--auth", "trust",
               "--role", "replica", "--repl-listen", f"127.0.0.1:{REPLICA_REPL}",
               "--cluster-secret-file", secret, "--follow", f"127.0.0.1:{LEADER_REPL}",
               "--max-connections", "100"],
              os.path.join(WORK, "replica.log"))
        if not wait_port(REPLICA_PORT):
            raise RuntimeError("replica did not listen")
        time.sleep(1.5)

        def wait_count(port, n, table="r", timeout=10):
            end = time.time() + timeout
            last = None
            while time.time() < end:
                try:
                    with conn(port) as qc:
                        last = sql(qc, f"SELECT count(*) FROM {table}")
                    if last and last[0][0] == n:
                        return last
                except Exception as e:
                    last = repr(e)
                time.sleep(0.15)
            return last

        with conn(LEADER_PORT) as c:
            sql(c, "DROP TABLE IF EXISTS r")
            sql(c, "CREATE TABLE r (ts TIMESTAMP, id LONG, v DOUBLE)")
            sql(c, "INSERT INTO r VALUES ('2026-12-11 10:00:00',1,10)")
        print("initial replica count:", wait_count(REPLICA_PORT, 1), flush=True)

        # 1. explicit UPDATE vs ALTER
        a = conn(LEADER_PORT); b = conn(LEADER_PORT)
        sql(a, "BEGIN")
        se = err_of(lambda: sql(a, "UPDATE r SET v = 99 WHERE id = 1"))
        sql(b, "SET statement_timeout = '500ms'")
        de = err_of(lambda: sql(b, "ALTER TABLE r ADD COLUMN z LONG DEFAULT 7"))
        ce = err_of(lambda: sql(a, "COMMIT"))
        try: sql(a, "ROLLBACK")
        except Exception: pass
        print(f"rep explicit UPDATE vs ALTER: stmt={se} ddl={de} commit={ce}", flush=True)
        print("  leader rows:", sql(conn(LEADER_PORT), "SELECT id,v FROM r ORDER BY id"),
              "replica rows:", sql(conn(REPLICA_PORT), "SELECT id,v FROM r ORDER BY id"),
              flush=True)
        a.close(); b.close()

        # reload table cleanly (ALTER may or may not have applied)
        with conn(LEADER_PORT) as c:
            try:
                sql(c, "ALTER TABLE r DROP COLUMN z")
            except Exception:
                pass
            sql(c, "DROP TABLE IF EXISTS r")
            sql(c, "CREATE TABLE r (ts TIMESTAMP, id LONG, v DOUBLE)")
            sql(c, "INSERT INTO r VALUES ('2026-12-11 10:00:00',1,10)")
        wait_count(REPLICA_PORT, 1)

        # 2. staged INSERT vs ALTER / DROP+CREATE / TRUNCATE
        for label, ddl in [
            ("ALTER", "ALTER TABLE r ADD COLUMN z LONG DEFAULT 7"),
            ("DROP+CREATE", "DROP TABLE r; CREATE TABLE r (ts TIMESTAMP, id LONG, v DOUBLE)"),
            ("TRUNCATE", "TRUNCATE TABLE r"),
        ]:
            with conn(LEADER_PORT) as c:
                try:
                    sql(c, "DROP TABLE IF EXISTS r")
                    sql(c, "CREATE TABLE r (ts TIMESTAMP, id LONG, v DOUBLE)")
                    sql(c, "INSERT INTO r VALUES ('2026-12-11 10:00:00',1,10)")
                except Exception:
                    pass
            wait_count(REPLICA_PORT, 1)
            a = conn(LEADER_PORT); b = conn(LEADER_PORT)
            sql(a, "BEGIN")
            ie = err_of(lambda: sql(a, "INSERT INTO r VALUES ('2026-12-11 10:30:00',2,20)"))
            de = err_of(lambda: sql(b, ddl))
            ce = err_of(lambda: sql(a, "COMMIT"))
            try: sql(a, "ROLLBACK")
            except Exception: pass
            lrows = sql(conn(LEADER_PORT), "SELECT id,v FROM r ORDER BY id")
            rrows = sql(conn(REPLICA_PORT), "SELECT id,v FROM r ORDER BY id")
            print(f"rep staged INSERT vs {label}: ins={ie} ddl={de} commit={ce} "
                  f"leader={lrows} replica={rrows}", flush=True)
            a.close(); b.close()

        # 3. autocommit UPDATE vs ALTER
        with conn(LEADER_PORT) as c:
            try:
                sql(c, "ALTER TABLE r DROP COLUMN z")
            except Exception:
                pass
            sql(c, "DROP TABLE IF EXISTS r")
            sql(c, "CREATE TABLE r (ts TIMESTAMP, id LONG, v DOUBLE)")
            sql(c, "INSERT INTO r VALUES ('2026-12-11 10:00:00',1,10)")
        wait_count(REPLICA_PORT, 1)
        # small table fast; make ALTER race using explicit update lock? autocommit UPDATE finishes fast
        # use a bigger table 200k to stretch UPDATE
        with conn(LEADER_PORT) as c:
            sql(c, "DROP TABLE IF EXISTS rb")
            sql(c, "CREATE TABLE rb (ts TIMESTAMP, id LONG, v DOUBLE)")
            with c.cursor() as cur:
                with cur.copy("COPY rb FROM STDIN") as cp:
                    buf = []
                    for i in range(1, 200001):
                        buf.append(f"2026-12-11 10:00:00\t{i}\t{i}\n")
                        if len(buf) >= 10000:
                            cp.write("".join(buf)); buf = []
                    if buf:
                        cp.write("".join(buf))
        print("rb replica pre-count:", wait_count(REPLICA_PORT, 200000, "rb"), flush=True)
        a = conn(LEADER_PORT); b = conn(LEADER_PORT)
        res = {}
        def upd():
            res["u"] = err_of(lambda: sql(a, "UPDATE rb SET v = v + 1"))
        import threading
        th = threading.Thread(target=upd, daemon=True); th.start()
        time.sleep(0.02)
        de = err_of(lambda: sql(b, "ALTER TABLE rb ADD COLUMN z LONG DEFAULT 7"))
        th.join(timeout=15)
        print(f"rep autocommit UPDATE vs ALTER: update={res.get('u')} ddl={de} "
              f"leader_count={sql(conn(LEADER_PORT), 'SELECT count(*) FROM rb')} "
              f"replica_count={wait_count(REPLICA_PORT, 200000, 'rb')}", flush=True)
        a.close(); b.close()
    except Exception:
        traceback.print_exc()
    finally:
        for p, log in procs:
            if p.poll() is None:
                try:
                    p.terminate()
                except Exception:
                    pass
        deadline = time.time() + 5
        for p, log in procs:
            while p.poll() is None and time.time() < deadline:
                time.sleep(0.05)
            if p.poll() is None:
                try:
                    p.kill()
                except Exception:
                    pass
        print("cleanup done", flush=True)


if __name__ == "__main__":
    main()

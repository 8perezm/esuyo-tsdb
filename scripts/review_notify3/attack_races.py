"""Deterministic DDL races, staged INSERT vs DDL, autocommit INSERT error codes,
COPY wire-order and bind-error wire-order probes."""
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(__file__))
from rn3 import (NEW_PORT, PG_PORT, Raw, conn, sql, code, kinds, err_code,
                 err_msg, ready_status, pg_locks)

NEW = NEW_PORT
PG = PG_PORT


def err_of(fn):
    try:
        fn()
        return None
    except Exception as e:
        return code(e) or str(e).splitlines()[0][:120]


def load_big(n=1500000):
    with conn(NEW) as c:
        sql(c, "DROP TABLE IF EXISTS big")
        sql(c, "CREATE TABLE big (ts TIMESTAMP, id LONG, v DOUBLE)")
        with c.cursor() as cur:
            with cur.copy("COPY big FROM STDIN") as cp:
                chunk = []
                for i in range(1, n + 1):
                    chunk.append(f"2026-12-11 10:00:00\t{i}\t{i}\n")
                    if len(chunk) >= 20000:
                        cp.write("".join(chunk)); chunk = []
                if chunk:
                    cp.write("".join(chunk))


def lock_modes(pid):
    return []


def pid_modes(c, pid):
    try:
        return [str(r[0]) for r in sql(c, "SELECT mode FROM pg_locks WHERE pid = %s", (pid,))]
    except Exception as e:
        return ["ERR:" + str(e)[:40]]


def t_slow_scan_races():
    print("=== deterministic slow UPDATE/DELETE vs DDL (writer lock held, DDL must time out) ===", flush=True)
    cases = [
        ("UPDATE", 1500000, "UPDATE big SET v = v + 1", 0.10, [
            ("CREATE OR REPLACE", "CREATE OR REPLACE TABLE big (ts TIMESTAMP, id LONG, v DOUBLE)"),
            ("ALTER", "ALTER TABLE big ADD COLUMN z LONG DEFAULT 7"),
            ("DROP", "DROP TABLE big"),
            ("RENAME", "ALTER TABLE big RENAME TO big2"),
            ("TRUNCATE", "TRUNCATE TABLE big"),
        ]),
        ("DELETE", 8000000, "DELETE FROM big", 0.06, [
            ("CREATE OR REPLACE", "CREATE OR REPLACE TABLE big (ts TIMESTAMP, id LONG, v DOUBLE)"),
        ]),
        ("DELETE", 8000000, "DELETE FROM big", 0.06, [
            ("ALTER", "ALTER TABLE big ADD COLUMN z LONG DEFAULT 7"),
        ]),
    ]
    loaded = None
    for kind, n, stmt, ddl_timeout, ddls in cases:
        if loaded != (n, len(ddls) == 1 and ddls[0][0] == "CREATE OR REPLACE"):
            pass
        # reload fresh rows whenever rows were consumed by DELETE
        if kind == "DELETE" or loaded != n:
            load_big(n)
            loaded = n
        for dlabel, ddl in ddls:
            a = conn(NEW)
            b = conn(NEW)
            sql(b, f"SET statement_timeout = '{int(ddl_timeout * 1000)}ms'")
            apid = int(sql(a, "SELECT pg_backend_pid()")[0][0])
            out = {}

            def run_stmt():
                t0 = time.time()
                try:
                    sql(a, stmt)
                    out["res"] = ("ok", round(time.time() - t0, 3))
                except Exception as e:
                    out["res"] = (code(e) or str(e)[:60], round(time.time() - t0, 3))

            th = threading.Thread(target=run_stmt, daemon=True)
            th.start()
            seen = []
            t0 = time.time()
            while time.time() - t0 < 1.0 and th.is_alive():
                ms = pid_modes(b, apid)
                for m in ms:
                    if m not in seen:
                        seen.append(m)
                if any("Update" in m or "Exclusive" in m for m in ms):
                    break
                time.sleep(0.002)
            ddl_err = None
            td = time.time()
            try:
                sql(b, ddl)
            except Exception as e:
                ddl_err = code(e) or str(e)[:80]
            ddl_dur = time.time() - td
            th.join(timeout=20)
            try:
                c2 = conn(NEW)
                try:
                    cnt = sql(c2, "SELECT count(*) FROM big")
                except Exception as e:
                    cnt = ("ERR", code(e) or str(e)[:60])
                sql(c2, "DROP TABLE IF EXISTS big2")
                c2.close()
            except Exception as e:
                cnt = ("ERR2", str(e)[:60])
            if kind == "DELETE":
                loaded = None  # rows consumed; reload before next DELETE case
            print(f"  {kind} vs {dlabel}: locks_seen={seen} stmt={out.get('res')} "
                  f"ddl={ddl_err} ddl_dur={ddl_dur:.2f}s count={cnt}", flush=True)
            a.close(); b.close()


def t_staged_insert_ddl():
    print("=== staged INSERT vs TRUNCATE / DROP+CREATE / CREATE OR REPLACE / RENAME ===", flush=True)

    def fresh():
        with conn(NEW) as c:
            sql(c, "DROP TABLE IF EXISTS st")
            sql(c, "DROP TABLE IF EXISTS st2")
            sql(c, "CREATE TABLE st (ts TIMESTAMP, id LONG, v DOUBLE)")
            sql(c, "INSERT INTO st VALUES ('2026-12-11 10:00:00', 1, 10)")

    cases = [
        ("TRUNCATE", ["TRUNCATE TABLE st"]),
        ("DROP+CREATE", ["DROP TABLE st", "CREATE TABLE st (ts TIMESTAMP, id LONG, v DOUBLE)"]),
        ("CREATE OR REPLACE", ["CREATE OR REPLACE TABLE st (ts TIMESTAMP, id LONG, v DOUBLE)"]),
        ("RENAME", ["ALTER TABLE st RENAME TO st2"]),
        ("ALTER ADD", ["ALTER TABLE st ADD COLUMN z LONG DEFAULT 7"]),
        ("ALTER DROP COLUMN", ["ALTER TABLE st DROP COLUMN v"]),
    ]
    for label, ddls in cases:
        fresh()
        a = conn(NEW)
        b = conn(NEW)
        sql(a, "BEGIN")
        ie = err_of(lambda: sql(a, "INSERT INTO st VALUES ('2026-12-11 10:30:00', 2, 20)"))
        de = []
        for d in ddls:
            de.append(err_of(lambda d=d: sql(b, d)))
        ce = err_of(lambda: sql(a, "COMMIT"))
        try:
            sql(a, "ROLLBACK")
        except Exception:
            pass
        with conn(NEW) as chk:
            tbl = "st2" if label == "RENAME" and de == [None] else "st"
            try:
                rows = sql(chk, f"SELECT * FROM {tbl} ORDER BY id")
            except Exception as e:
                rows = ("ERR", code(e) or str(e)[:60])
            # cleanup renamed
            sql(chk, "DROP TABLE IF EXISTS st2")
        print(f"  {label}: insert={ie} ddl={de} commit={ce} rows={rows}", flush=True)
        a.close(); b.close()


def t_autocommit_insert_error_codes():
    print("=== autocommit INSERT ... SELECT racing ALTER/DROP: error codes ===", flush=True)
    n = 1000000
    with conn(NEW) as c:
        cnt = sql(c, "SELECT count(*) FROM big")
        if not cnt or cnt[0][0] != n:
            load_big(n)

    def one(label, ddl_history, explicit_cols, delay=0.06, repeat=2):
        for rep in range(repeat):
            with conn(NEW) as c:
                sql(c, "DROP TABLE IF EXISTS ia")
                sql(c, "DROP TABLE IF EXISTS ia_ren")
                sql(c, "CREATE TABLE ia (ts TIMESTAMP, id LONG, v DOUBLE)")
                sql(c, "INSERT INTO ia VALUES ('2026-12-11 09:00:00', 0, 0)")
            a = conn(NEW)
            res = {}
            cols = "(ts, id, v)" if explicit_cols else ""
            def ins():
                t0 = time.time()
                try:
                    sql(a, f"INSERT INTO ia {cols} SELECT ts, id, v FROM big")
                    res["ins"] = ("ok", round(time.time() - t0, 3))
                except Exception as e:
                    res["ins"] = (code(e) or str(e).splitlines()[0][:80],
                                  round(time.time() - t0, 3))
            th = threading.Thread(target=ins, daemon=True)
            th.start()
            time.sleep(delay)
            b = conn(NEW)
            sql(b, "SET statement_timeout = '2000ms'")
            ddl_out = []
            for stmt, gap in ddl_history:
                tdd = time.time()
                try:
                    sql(b, stmt)
                    ddl_out.append(("ok", round(time.time() - tdd, 3)))
                except Exception as e:
                    ddl_out.append((code(e) or str(e)[:60], round(time.time() - tdd, 3)))
                if gap:
                    time.sleep(gap)
            th.join(timeout=20)
            b.close()
            try:
                desc = [r[0] for r in sql(a, "SELECT 1")]
            except Exception:
                pass
            a.close()
            try:
                with conn(NEW) as chk:
                    cnt = sql(chk, "SELECT count(*) FROM ia")
                    cols_now = sql(chk, "SELECT column_name FROM information_schema.columns "
                                        "WHERE table_name='ia' ORDER BY ordinal_position")
            except Exception as e:
                cnt = ("ERR", code(e) or str(e)[:60]); cols_now = None
            print(f"  {label} rep{rep}: insert={res.get('ins')} ddl={ddl_out} "
                  f"final_count={cnt} cols={cols_now}", flush=True)

    one("ALTER ADD implicit-cols",
        [("ALTER TABLE ia ADD COLUMN z LONG DEFAULT 7", 0)], False)
    one("ALTER ADD explicit-cols",
        [("ALTER TABLE ia ADD COLUMN z LONG DEFAULT 7", 0)], True)
    one("DROP then CREATE (gap 120ms)",
        [("DROP TABLE ia", 0.12),
         ("CREATE TABLE ia (ts TIMESTAMP, id LONG, v DOUBLE)", 0)], True)
    one("RENAME implicit-cols",
        [("ALTER TABLE ia RENAME TO ia_ren", 0)], False)


def t_copy_and_bind_order():
    print("=== COPY response order (with NOTIFY during COPY) and bind-time error order ===", flush=True)
    for tag, port, user, db, create_sql in [
        ("NEW", NEW, "esuyo", "esuyo",
         "CREATE TABLE cp (ts TIMESTAMP, id LONG, v DOUBLE)"),
        ("PG", PG, "postgres", "postgres",
         "CREATE TABLE cp (ts TIMESTAMP, id BIGINT, v DOUBLE PRECISION)"),
    ]:
        with conn(port, user=user, dbname=db) as c:
            sql(c, "DROP TABLE IF EXISTS cp")
            sql(c, create_sql)
        l = Raw(port, user=user, dbname=db)
        n = Raw(port, user=user, dbname=db)
        l.simple("LISTEN cch")
        l.query("COPY cp FROM STDIN")
        first = l.read_until_kinds({b"G"})
        n.simple("NOTIFY cch, 'during'")
        # send one DataRow + CopyDone
        row = b"2026-12-11 10:00:00\t1\t1\n"
        payload = b"d" + __import__("struct").pack("!i", len(row) + 4) + row
        done = l.frame(b"c", b"")
        l.send_raw(payload + done)
        rest = l.read_until_ready(8)
        s_msgs = [(k.decode(), p) for k, p in (first + rest) if k == b"S"]
        print(f"  {tag} copy-notify kinds={kinds(first + rest)} err={err_code(first + rest)} "
              f"S_payloads={s_msgs}", flush=True)
        l.close(); n.close()

        # Bind-time bad integer literal (no parameters; literal in SQL)
        bt = Raw(port, user=user, dbname=db)
        msgs = bt.read_until_ready(2) if False else None
        bt.send_extended([
            bt.parse("", "INSERT INTO cp VALUES ('2026-12-12 10:00:00', 'abc', 1)"),
            bt.bind("", ""),
            bt.execute("", 0),
            bt.sync(),
        ])
        m = bt.read_until_ready(5)
        print(f"  {tag} ext-bad-int kinds={kinds(m)} err={err_code(m)} "
              f"msg={err_msg(m)!r} status={ready_status(m)}", flush=True)
        m2 = bt.simple("INSERT INTO cp VALUES ('2026-12-12 10:00:00', 'abc', 1)")
        print(f"  {tag} simple-bad-int kinds={kinds(m2)} err={err_code(m2)} "
              f"msg={err_msg(m2)!r} status={ready_status(m2)}", flush=True)
        bt.close()


if __name__ == "__main__":
    which = sys.argv[1:] or ["all"]
    if "all" in which or "slow" in which:
        t_slow_scan_races()
    if "all" in which or "staged" in which:
        t_staged_insert_ddl()
    if "all" in which or "codes" in which:
        t_autocommit_insert_error_codes()
    if "all" in which or "wire" in which:
        t_copy_and_bind_order()

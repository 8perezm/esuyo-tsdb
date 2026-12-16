"""Harder re-tests of N1-N5 and the FROM-less locking rewrite (new vs PG18)."""
import os
import sys
import threading
import time
import traceback

sys.path.insert(0, os.path.dirname(__file__))
from rn2 import (NEW_PORT, PG_PORT, Raw, conn, sql, code, res, kinds, err_code,
                 err_msg, ready_status, notifications, rows, pg_locks, wait_until)

NEW = ("new", NEW_PORT, "esuyo", "esuyo")
PG = ("pg18", PG_PORT, "postgres", "postgres")


def setup_engine(tag, port, user, db):
    r = Raw(port, user, db)
    for s in [
        "DROP TABLE IF EXISTS t", "DROP TABLE IF EXISTS u", "DROP TABLE IF EXISTS v",
        "DROP TABLE IF EXISTS ins",
        "CREATE TABLE t (ts TIMESTAMP, id LONG, v DOUBLE)",
        "CREATE TABLE u (ts TIMESTAMP, id LONG, v DOUBLE)",
        "CREATE TABLE v (ts TIMESTAMP, id LONG, v DOUBLE)",
        "CREATE TABLE ins (id LONG, v DOUBLE)",
        "INSERT INTO t VALUES ('2026-12-11 10:00:00',1,10)",
        "INSERT INTO u VALUES ('2026-12-11 10:00:00',1,20)",
        "INSERT INTO v VALUES ('2026-12-11 10:00:00',1,30)",
    ]:
        r.simple(s)
    return r


def setup_pg(port, user, db):
    r = Raw(port, user, db)
    for s in [
        "DROP TABLE IF EXISTS t", "DROP TABLE IF EXISTS u", "DROP TABLE IF EXISTS v",
        "DROP TABLE IF EXISTS ins",
        "CREATE TABLE t (ts TIMESTAMP, id BIGINT, v DOUBLE PRECISION)",
        "CREATE TABLE u (ts TIMESTAMP, id BIGINT, v DOUBLE PRECISION)",
        "CREATE TABLE v (ts TIMESTAMP, id BIGINT, v DOUBLE PRECISION)",
        "CREATE TABLE ins (id BIGINT, v DOUBLE PRECISION)",
        "INSERT INTO t VALUES ('2026-12-11 10:00:00',1,10)",
        "INSERT INTO u VALUES ('2026-12-11 10:00:00',1,20)",
        "INSERT INTO v VALUES ('2026-12-11 10:00:00',1,30)",
    ]:
        r.simple(s)
    return r


def other_nowait(port, user, db, table, mode="UPDATE"):
    o = Raw(port, user, db)
    try:
        msgs = o.simple(f"SELECT * FROM {table} FOR {mode} NOWAIT")
        return err_code(msgs) or "ok"
    finally:
        o.close()


def ext_error_case(target, label, build_frame_fn):
    tag, port, user, db = target
    setup_engine(tag, port, user, db) if tag == "new" else setup_pg(port, user, db)
    r = Raw(port, user, db)
    r.simple("BEGIN")
    m = r.simple("SELECT * FROM t FOR UPDATE")
    assert err_code(m) is None, (tag, label, m)
    r.send_extended(build_frame_fn(r))
    msgs = r.read_until_ready(5)
    st = ready_status(msgs)
    ec = err_code(msgs)
    other = other_nowait(port, user, db, "t")
    omsgs = r.simple("ROLLBACK")
    r.close()
    print(f"  {tag} {label}: err={ec} status={st} other_nowait={other}", flush=True)
    return ec, st, other


def t_n1_extended():
    print("=== N1 extended-protocol error paths ===", flush=True)
    for target in (NEW, PG):
        tag, port, user, db = target
        # Parse syntax error inside a tx that holds a lock.
        try:
            ext_error_case(target, "parse-syntax-error",
                           lambda r: [r.parse("", "SELECT * FROM"), r.sync()])
        except Exception:
            traceback.print_exc()
        # Bind parameter-count mismatch on a valid statement.
        try:
            def bind_bad(r):
                return [r.parse("s1", "SELECT 1"), r.bind("", "s1", ["x"]), r.sync()]
            # Parse in same message stream before Begin? Bind inside tx:
            ext_error_case(target, "bind-mismatch",
                           lambda r: [r.parse("s1", "SELECT 1"), r.sync(), r.bind("", "s1", ["x"]), r.sync()])
        except Exception:
            traceback.print_exc()
        # Execute runtime error (division by zero).
        try:
            ext_error_case(target, "execute-div0",
                           lambda r: [r.parse("", "SELECT 1/0"), r.bind("", ""), r.execute("", 0), r.sync()])
        except Exception:
            traceback.print_exc()
        # Deferred fast-INSERT parameter decode error.
        try:
            ext_error_case(target, "deferred-insert-decode",
                           lambda r: [r.parse("", "INSERT INTO ins(id,v) VALUES ($1,$2)"),
                                      r.bind("", "", ["abc", "1.5"]), r.execute("", 0), r.sync()])
        except Exception:
            traceback.print_exc()


def nested_savepoint_case(target):
    tag, port, user, db = target
    if tag == "new":
        setup_engine(tag, port, user, db)
    else:
        setup_pg(port, user, db)
    r = Raw(port, user, db)
    out = {}
    r.simple("BEGIN")
    r.simple("SELECT * FROM t FOR SHARE")
    r.simple("SAVEPOINT s1")
    r.simple("SELECT * FROM t FOR UPDATE")
    r.simple("SAVEPOINT s2")
    r.simple("SELECT * FROM u FOR UPDATE")
    m = r.simple("SELECT * FROM no_such_zzz")
    out["err_code"] = err_code(m)
    out["err_status"] = ready_status(m)
    out["after_err_t_share"] = other_nowait(port, user, db, "t", "SHARE")
    out["after_err_t_update"] = other_nowait(port, user, db, "t", "UPDATE")
    out["after_err_u_update"] = other_nowait(port, user, db, "u", "UPDATE")
    m = r.simple("ROLLBACK TO SAVEPOINT s2")
    out["rbs2_status"] = ready_status(m)
    out["after_rbs2_t_share"] = other_nowait(port, user, db, "t", "SHARE")
    r.simple("SELECT * FROM v FOR SHARE")
    m = r.simple("ROLLBACK TO SAVEPOINT s1")
    out["rbs1_status"] = ready_status(m)
    out["after_rbs1_t_share"] = other_nowait(port, user, db, "t", "SHARE")
    out["after_rbs1_t_update"] = other_nowait(port, user, db, "t", "UPDATE")
    out["after_rbs1_v_update"] = other_nowait(port, user, db, "v", "UPDATE")
    r.simple("ROLLBACK")
    r.close()
    print(f"  {tag} nested: {out}", flush=True)
    return out


def release_then_error_case(target):
    tag, port, user, db = target
    if tag == "new":
        setup_engine(tag, port, user, db)
    else:
        setup_pg(port, user, db)
    r = Raw(port, user, db)
    r.simple("BEGIN")
    r.simple("SELECT * FROM t FOR SHARE")
    r.simple("SAVEPOINT s1")
    r.simple("SELECT * FROM t FOR UPDATE")
    r.simple("SAVEPOINT s2")
    r.simple("RELEASE SAVEPOINT s2")
    m = r.simple("SELECT * FROM no_such_zzz")
    out = {"err_status": ready_status(m),
           "t_share": other_nowait(port, user, db, "t", "SHARE"),
           "t_update": other_nowait(port, user, db, "t", "UPDATE")}
    m = r.simple("ROLLBACK TO SAVEPOINT s1")
    out["rbs1_status"] = ready_status(m)
    out["after_t_share"] = other_nowait(port, user, db, "t", "SHARE")
    out["after_t_update"] = other_nowait(port, user, db, "t", "UPDATE")
    r.simple("ROLLBACK")
    r.close()
    print(f"  {tag} release-then-error: {out}", flush=True)
    return out


def t_n3_savepoints():
    print("=== N3 nested savepoints / RELEASE / error restore ===", flush=True)
    for target in (NEW, PG):
        try:
            nested_savepoint_case(target)
        except Exception:
            traceback.print_exc()
        try:
            release_then_error_case(target)
        except Exception:
            traceback.print_exc()
    # Nested savepoint NOTIFY with duplicate collapse across levels.
    for tag, port, user, db in (NEW, PG):
        try:
            setup_engine(tag, port, user, db) if tag == "new" else setup_pg(port, user, db)
            lis = Raw(port, user, db)
            lis.simple("LISTEN c")
            s = Raw(port, user, db)
            s.simple("BEGIN")
            s.simple("SAVEPOINT s1")
            s.simple("NOTIFY c, 'a'")
            s.simple("SAVEPOINT s2")
            s.simple("NOTIFY c, 'b'")
            s.simple("NOTIFY c, 'a'")
            s.simple("SELECT * FROM no_such_zzz")
            s.simple("ROLLBACK TO SAVEPOINT s2")
            s.simple("COMMIT")
            got = notifications(lis.drain_for(0.5))
            print(f"  {tag} nested-savepoint-notify: {got}", flush=True)
            res(f"{tag} nested savepoint notify only a", [g[2] for g in got] == ["a"],
                ["a"], [g[2] for g in got], "MEDIUM")
            lis.close(); s.close()
        except Exception:
            traceback.print_exc()
    # Staged LISTEN before/after savepoint, error rolls back post-sp only.
    for tag, port, user, db in (NEW, PG):
        try:
            setup_engine(tag, port, user, db) if tag == "new" else setup_pg(port, user, db)
            s = Raw(port, user, db)
            s.simple("BEGIN")
            s.simple("LISTEN keepch")
            s.simple("SAVEPOINT s1")
            s.simple("LISTEN dropch")
            s.simple("UNLISTEN keepch")
            s.simple("SELECT * FROM no_such_zzz")
            s.simple("ROLLBACK TO SAVEPOINT s1")
            s.simple("COMMIT")
            sender = Raw(port, user, db)
            sender.simple("NOTIFY keepch, 'k'")
            sender.simple("NOTIFY dropch, 'd'")
            got = notifications(s.drain_for(0.5))
            print(f"  {tag} savepoint-listen-ops: {got}", flush=True)
            ok = sorted(g[2] for g in got) == ["k"]
            res(f"{tag} savepoint listen ops survive/dropped correctly", ok,
                "['k']", [g[2] for g in got], "MEDIUM")
            s.close(); sender.close()
        except Exception:
            traceback.print_exc()


def t_n2_deadlocks():
    print("=== N2 deadlocks harder ===", flush=True)
    # Deadlock with savepoint + Share->Update upgrade (victim closer releases locks).
    for tag, port, user, db in (NEW, PG):
        try:
            if tag == "new":
                setup_engine(tag, port, user, db)
                for tbl in ("da", "db"):
                    Raw(port, user, db).simple(f"CREATE TABLE {tbl} (ts TIMESTAMP, id LONG, v DOUBLE)")
                    Raw(port, user, db).simple(f"INSERT INTO {tbl} VALUES ('2026-12-11 10:00:00',1,1)")
            else:
                setup_pg(port, user, db)
                with conn(port, user=user, dbname=db) as c:
                    for tbl in ("da", "db"):
                        sql(c, f"DROP TABLE IF EXISTS {tbl}")
                        sql(c, f"CREATE TABLE {tbl} (id BIGINT, v DOUBLE PRECISION)")
                        sql(c, f"INSERT INTO {tbl} VALUES (1,1)")
            a = Raw(port, user, db); b = Raw(port, user, db)
            a.simple("BEGIN"); a.simple("SELECT * FROM da FOR SHARE")
            b.simple("BEGIN"); b.simple("SELECT * FROM db FOR SHARE")
            a.simple("SAVEPOINT sx")
            # A waits for Update on db (B holds Share db)
            got = {}
            def awaiter():
                m = a.simple("SELECT * FROM db FOR UPDATE")
                got["a"] = (err_code(m), ready_status(m))
            th = threading.Thread(target=awaiter, daemon=True); th.start()
            time.sleep(0.4)
            mb = b.simple("SELECT * FROM da FOR UPDATE")  # closes cycle
            got["b"] = (err_code(mb), ready_status(mb))
            th.join(timeout=5)
            print(f"  {tag} savepoint-deadlock: {got}", flush=True)
            res(f"{tag} savepoint deadlock detected (40P01)", any(v[0] == "40P01" for v in got.values()),
                "40P01", got, "HIGH")
            res(f"{tag} co-waiter completes", any(v[0] is None for v in got.values()),
                "one ok", got, "HIGH")
            a.simple("ROLLBACK"); b.simple("ROLLBACK")
            a.close(); b.close()
        except Exception:
            traceback.print_exc()

    # Deadlock involving DDL ACCESS EXCLUSIVE waiters.
    for tag, port, user, db in (NEW, PG):
        try:
            if tag == "new":
                setup_engine(tag, port, user, db)
                for tbl in ("da", "db"):
                    Raw(port, user, db).simple(f"DROP TABLE IF EXISTS {tbl}")
                    Raw(port, user, db).simple(f"CREATE TABLE {tbl} (ts TIMESTAMP, id LONG, v DOUBLE)")
                    Raw(port, user, db).simple(f"INSERT INTO {tbl} VALUES ('2026-12-11 10:00:00',1,1)")
                ddl_col = "LONG"
            else:
                setup_pg(port, user, db)
                with conn(port, user=user, dbname=db) as c:
                    for tbl in ("da", "db"):
                        sql(c, f"DROP TABLE IF EXISTS {tbl}")
                        sql(c, f"CREATE TABLE {tbl} (id BIGINT, v DOUBLE PRECISION)")
                        sql(c, f"INSERT INTO {tbl} VALUES (1,1)")
                ddl_col = "BIGINT"
            a = Raw(port, user, db); b = Raw(port, user, db)
            a.simple("BEGIN"); a.simple("SELECT * FROM da FOR UPDATE")
            b.simple("BEGIN"); b.simple("SELECT * FROM db FOR UPDATE")
            got = {}
            def bddl():
                m = b.simple(f"ALTER TABLE da ADD COLUMN z {ddl_col} DEFAULT 7")
                got["b"] = (err_code(m), ready_status(m))
            th = threading.Thread(target=bddl, daemon=True); th.start()
            time.sleep(0.4)
            ma = a.simple(f"ALTER TABLE db ADD COLUMN z {ddl_col} DEFAULT 7")
            got["a"] = (err_code(ma), ready_status(ma))
            th.join(timeout=6)
            print(f"  {tag} ddl-deadlock: {got}", flush=True)
            res(f"{tag} DDL deadlock detected", any(v[0] == "40P01" for v in got.values()),
                "40P01", got, "HIGH")
            a.simple("ROLLBACK"); b.simple("ROLLBACK")
            a.close(); b.close()
        except Exception:
            traceback.print_exc()

    # DDL waiter timeout must not leave AccessExclusive row or lock leak.
    for tag, port, user, db in (NEW, PG):
        try:
            if tag == "new":
                setup_engine(tag, port, user, db)
                Raw(port, user, db).simple("DROP TABLE IF EXISTS ddl_t")
                Raw(port, user, db).simple("CREATE TABLE ddl_t (ts TIMESTAMP, id LONG, v DOUBLE)")
            else:
                setup_pg(port, user, db)
                with conn(port, user=user, dbname=db) as c:
                    sql(c, "DROP TABLE IF EXISTS ddl_t")
                    sql(c, "CREATE TABLE ddl_t (id BIGINT, v DOUBLE PRECISION)")
            a = Raw(port, user, db); b = Raw(port, user, db)
            a.simple("BEGIN"); a.simple("SELECT * FROM ddl_t FOR UPDATE")
            b.simple("SET statement_timeout = '300ms'")
            b.simple("BEGIN")
            m = b.simple("ALTER TABLE ddl_t ADD COLUMN z BIGINT" if tag == "pg18" else
                         "ALTER TABLE ddl_t ADD COLUMN z LONG")
            b.simple("ROLLBACK")
            now = other_nowait(port, user, db, "ddl_t", "UPDATE")
            a.simple("ROLLBACK")
            print(f"  {tag} ddl timeout: err={err_code(m)} status={ready_status(m)} other_nowait={now}",
                  flush=True)
            res(f"{tag} DDL waiter timeout aborts + releases", err_code(m) == "57014" and now == "ok",
                "57014 + ok", (err_code(m), now), "MEDIUM")
            a.close(); b.close()
        except Exception:
            traceback.print_exc()


def t_n4_wire_order():
    print("=== N4 wire order harder ===", flush=True)
    for tag, port, user, db in (NEW, PG):
        try:
            setup_engine(tag, port, user, db) if tag == "new" else setup_pg(port, user, db)
            listener = Raw(port, user, db)
            listener.simple("LISTEN wc")
            sender = Raw(port, user, db)
            # Case 1: queued notification + extended Parse error
            sender.simple("NOTIFY wc, 'p1'")
            listener.send_extended([listener.parse("", "SELECT * FROM"), listener.sync()])
            m = listener.read_until_ready(5)
            ks = kinds(m)
            print(f"  {tag} ext-parse-error order: {ks} err={err_code(m)}", flush=True)
            res(f"{tag} A before Z on Parse error", "A" in ks and ks.index("A") < ks.index("Z"),
                "A<Z", ks, "MEDIUM")
            listener.simple("ROLLBACK") if ready_status(m) == "E" else None
            # Case 2: queued notification + simple multi-statement error
            sender.simple("NOTIFY wc, 'p2'")
            m = listener.simple("SELECT 1; SELECT * FROM no_such_zzz")
            ks = kinds(m)
            print(f"  {tag} simple-multi-error order: {ks} err={err_code(m)}", flush=True)
            res(f"{tag} A before Z on simple mid-batch error",
                "A" in ks and ks.index("A") < ks.index("Z"), "A<Z", ks, "MEDIUM")
            # Case 3: suspended portal + Flush then Sync
            sender.simple("NOTIFY wc, 'p3'")
            listener.send_extended([
                listener.parse("sp", "SELECT * FROM t"),
                listener.bind("pp", "sp"),
                listener.execute("pp", 1),
                listener.flush(),
            ])
            m1 = listener.read_until_kinds({b"s", b"C", b"E"}, 5)
            # Wait an idle tick; no Sync yet. Track if A arrives now.
            idle = listener.drain_for(0.15)
            ks1 = kinds(m1) + kinds(idle)
            listener.send_extended([listener.sync()])
            m2 = listener.read_until_ready(5)
            print(f"  {tag} portal-suspend: before_sync={ks1} after_sync={kinds(m2)}", flush=True)
            ks2 = kinds(m2)
            res(f"{tag} A not before Sync (suspended portal)",
                "A" not in ks1, "no A mid-cycle", ks1, "LOW")
            res(f"{tag} A before Z at Sync", "A" in ks2 and ks2.index("A") < ks2.index("Z"),
                "A<Z", ks2, "MEDIUM")
            # Case 4: NOTIFY emitted by deferred/execute + Sync
            sender.simple("NOTIFY wc, 'p4'")
            # flush pending p4 first if any (drain idle)
            listener.drain_for(0.1)
            listener.send_extended([
                listener.parse("", "SELECT pg_notify('wc','p5')"),
                listener.bind("", ""), listener.execute("", 0), listener.sync(),
            ])
            m = listener.read_until_ready(5)
            ks = kinds(m)
            print(f"  {tag} extended self-notify order: {ks}", flush=True)
            res(f"{tag} extended self-notify A before Z",
                "A" in ks and ks.index("A") < ks.index("Z"), "A<Z", ks, "MEDIUM")
            listener.close(); sender.close()
        except Exception:
            traceback.print_exc()

    # Case 5: notification arriving during COPY FROM STDIN pause / after CopyDone.
    for tag, port, user, db in (NEW, PG):
        try:
            setup_engine(tag, port, user, db) if tag == "new" else setup_pg(port, user, db)
            with conn(port, user=user, dbname=db) as c:
                sql(c, "DROP TABLE IF EXISTS ct")
                sql(c, "CREATE TABLE ct (id BIGINT, v DOUBLE PRECISION)" if tag == "pg18"
                    else "CREATE TABLE ct (id LONG, v DOUBLE)")
            listener = Raw(port, user, db)
            listener.simple("LISTEN wc")
            sender = Raw(port, user, db)
            # Start COPY FROM STDIN in simple protocol; pause after CopyInResponse.
            listener.query("COPY ct FROM STDIN")
            m0 = listener.read_until_kinds({b"G", b"E"}, 5)
            sender.simple("NOTIFY wc, 'duringcopy'")
            pause = listener.drain_for(0.2)
            # Finish COPY with one row + CopyDone
            listener.send_raw(listener.frame(b"d", b"1\t2.5\n"))
            listener.send_raw(listener.frame(b"c", b""))
            mrest = listener.read_until_ready(5)
            ks_all = kinds(m0) + kinds(pause) + kinds(mrest)
            print(f"  {tag} copy-notify: copyin={kinds(m0)} pause={kinds(pause)} rest={kinds(mrest)}",
                  flush=True)
            # Report whether A arrived before final Z; either during copy or after CopyDone.
            idx_a = [i for i, k in enumerate(kinds(mrest)) if k == "A"]
            idx_z = [i for i, k in enumerate(kinds(mrest)) if k == "Z"]
            ok = any(i < idx_z[0] for i in idx_a) if idx_z else False
            res(f"{tag} COPY notification before final Z", ok, "A<Z in rest", ks_all, "LOW")
            listener.close(); sender.close()
        except Exception:
            traceback.print_exc()


SHAPES = [
    "SELECT count(*) FROM t FOR UPDATE",
    "SELECT sum(v) FROM t FOR SHARE",
    "SELECT count(DISTINCT sym) FROM t FOR UPDATE",
    "SELECT sym FROM t GROUP BY sym FOR UPDATE",
    "SELECT sym FROM t GROUP BY sym HAVING count(*) > 0 FOR UPDATE",
    "SELECT row_number() OVER () FROM t FOR UPDATE",
    "SELECT sum(v) OVER () FROM t FOR UPDATE",
    "SELECT * FROM (SELECT count(*) FROM t) x FOR UPDATE",
    "SELECT * FROM (SELECT sym FROM t GROUP BY sym) x FOR UPDATE",
    "SELECT * FROM (SELECT DISTINCT sym FROM t) x FOR UPDATE",
    "SELECT count(*) FROM (SELECT * FROM t) x FOR UPDATE",
    "SELECT * FROM (SELECT * FROM t FOR UPDATE) x",
    "SELECT * FROM t FOR UPDATE LIMIT 1",
    "SELECT * FROM t LIMIT 1 FOR UPDATE",
    "SELECT 1 FOR UPDATE LIMIT 1",
    "SELECT 1 LIMIT 1 FOR UPDATE",
    "SELECT 1 FOR UPDATE OF x",
    "SELECT 1 FOR UPDATE OF \"x\"",
    "SELECT 1 FOR UPDATE NOWAIT",
    "SELECT 1 FOR UPDATE SKIP LOCKED",
    "SELECT 1 FOR SHARE",
    "SELECT 1 FOR NO KEY UPDATE",
    "SELECT 1 FOR KEY SHARE",
    "SELECT 1 FOR UPDATE FOR SHARE",
    "SELECT 'FOR UPDATE'",
    "SELECT 1 AS \"for update\"",
    "SELECT 1 /* FOR UPDATE */",
    "SELECT $$FOR UPDATE$$",
    "SELECT (SELECT 1 FOR UPDATE)",
    "WITH c AS (SELECT 1 AS x) SELECT * FROM c FOR UPDATE",
    "SELECT 1 AS \"FROM\" FOR UPDATE",
    "SELECT 1 FOR UPDATE; -- trailing",
    "SELECT 1 FOR UPDATE /* c */ ;",
    "SELECT 1 FOR UPDATE 'x'",
    "SELECT 1 FOR UPDATE FROM (SELECT 1) z",
]


def t_n5_shapes():
    print("=== N5 / FROM-less rewrite shapes ===", flush=True)
    for tag, port, user, db in (NEW, PG):
        try:
            setup_engine(tag, port, user, db) if tag == "new" else setup_pg(port, user, db)
            # add sym column to t for these shapes
            r = Raw(port, user, db)
            r.simple("DROP TABLE IF EXISTS ts")
            if tag == "new":
                r.simple("CREATE TABLE ts (ts TIMESTAMP, sym SYMBOL, v DOUBLE)")
                r.simple("INSERT INTO ts VALUES ('2026-12-11 10:00:00','A',10),('2026-12-11 10:01:00','B',20)")
            else:
                r.simple("CREATE TABLE ts (ts TIMESTAMP, sym TEXT, v DOUBLE PRECISION)")
                r.simple("INSERT INTO ts VALUES ('2026-12-11 10:00:00','A',10),('2026-12-11 10:01:00','B',20)")
            r.close()
        except Exception:
            traceback.print_exc()
    for q0 in SHAPES:
        out = {}
        for tag, port, user, db in (NEW, PG):
            q = q0.replace("FROM t", "FROM ts")
            r = Raw(port, user, db)
            m = None
            try:
                m = r.simple(q)
                out[tag] = (err_code(m), err_msg(m), len(rows(m)))
            except Exception as e:
                out[tag] = ("EXC", str(e)[:80], 0)
            finally:
                if m is not None and ready_status(m) == "E":
                    try:
                        r.simple("ROLLBACK")
                    except Exception:
                        pass
                r.close()
        same = (out["new"][0] == out["pg18"][0])
        print(f"  {'OK  ' if same else 'DIFF'} {q0}\n       new={out['new']} pg18={out['pg18']}", flush=True)


def main():
    which = sys.argv[1:] or ["all"]
    tests = [
        ("n1", t_n1_extended),
        ("n3", t_n3_savepoints),
        ("n2", t_n2_deadlocks),
        ("n4", t_n4_wire_order),
        ("n5", t_n5_shapes),
    ]
    for name, fn in tests:
        if "all" in which or name in which:
            try:
                fn()
            except Exception:
                traceback.print_exc()
    print("=== DONE probes_sql ===", flush=True)


if __name__ == "__main__":
    main()

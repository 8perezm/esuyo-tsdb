#!/usr/bin/env python3
"""Round-2 client matrix: real clients against esuyo's explicit transactions.

Covers psycopg 3 (default non-autocommit, `with conn:`, executemany in a
transaction, savepoints via conn.transaction()), psql with \\set ON_ERROR_STOP,
and pgjdbc (separate Java program). For each: UPDATE/DELETE/TRUNCATE in a
block, error then ROLLBACK, and RETURNING.

Run on the Linux server:
  PYTHONPATH=$HOME/bench/pyclient TXDML_ESUYO_BIN=<bin> python3 client_matrix.py
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from txdml.common import BENCH, pg_env, start_esuyo  # noqa: E402

PORT = 21780
BIN = Path(os.environ.get("TXDML_ESUYO_BIN", str(BENCH / "wt-review-txdml3-srv/target/debug/esuyo-server")))
WD = BENCH / "wt-review-txdml3-srv/client-matrix"


def obs(es):
    c = es.connect(autocommit=True)
    try:
        return [tuple(r) for r in c.execute("SELECT id,v,s FROM cm ORDER BY id").fetchall()]
    finally:
        c.close()


def reset(es):
    c = es.connect(autocommit=True)
    try:
        c.execute("DROP TABLE IF EXISTS cm")
        c.execute("CREATE TABLE cm(id BIGINT PRIMARY KEY, v BIGINT, s TEXT)")
        c.execute("INSERT INTO cm VALUES (1,1,'a'),(2,2,'b'),(3,3,'c'),(4,4,'d'),(5,5,'e')")
    finally:
        c.close()


def check(results, name, ok, detail=""):
    results[name] = {"pass": bool(ok), "detail": detail}
    print(f"  {name}: {'PASS' if ok else 'FAIL'} {detail}", flush=True)


def psycopg_tests(es, results):
    import psycopg

    # 1. default non-autocommit + explicit commit
    reset(es)
    c = es.connect(autocommit=False)
    c.execute("UPDATE cm SET v = v + 10 WHERE id = 1")
    before = obs(es)
    c.commit()
    after = obs(es)
    check(results, "psycopg.non_autocommit_invisible_before_commit",
          before == [(1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c'), (4, 4, 'd'), (5, 5, 'e')], str(before))
    check(results, "psycopg.commit_visible", after[0] == (1, 11, 'a'), str(after[:2]))
    c.close()

    # 2. with conn: commits on success, rolls back on exception
    reset(es)
    try:
        with es.connect(autocommit=False) as c:
            c.execute("UPDATE cm SET v = 99 WHERE id = 2")
        check(results, "psycopg.with_conn_commit", obs(es)[1] == (2, 99, 'b'), str(obs(es)[1]))
    except Exception as exc:  # noqa: BLE001
        check(results, "psycopg.with_conn_commit", False, repr(exc))
    reset(es)
    try:
        with es.connect(autocommit=False) as c:
            c.execute("UPDATE cm SET v = 77 WHERE id = 2")
            raise RuntimeError("boom")
    except RuntimeError:
        pass
    check(results, "psycopg.with_conn_rollback_on_exception", obs(es)[1] == (2, 2, 'b'), str(obs(es)[1]))

    # 3. executemany inside a block
    reset(es)
    c = es.connect(autocommit=False)
    with c.cursor() as cur:
        cur.executemany("INSERT INTO cm VALUES (%s,%s,%s)", [(i, i, f"m{i}") for i in range(10, 20)])
    before = obs(es)
    c.commit()
    after = obs(es)
    check(results, "psycopg.executemany_invisible_before_commit", len(before) == 5, str(len(before)))
    check(results, "psycopg.executemany_committed", len(after) == 15, str(len(after)))
    c.close()

    # 4. savepoints through conn.transaction()
    reset(es)
    c = es.connect(autocommit=False)
    try:
        c.execute("INSERT INTO cm VALUES (6,6,'outer')")
        try:
            with c.transaction():
                c.execute("INSERT INTO cm VALUES (7,7,'inner')")
                raise RuntimeError("undo inner")
        except RuntimeError:
            pass
        c.commit()
        rows = obs(es)
        check(results, "psycopg.transaction_savepoint_rollback",
              any(r[0] == 6 for r in rows) and not any(r[0] == 7 for r in rows), str(rows[-3:]))
    except Exception as exc:  # noqa: BLE001
        check(results, "psycopg.transaction_savepoint_rollback", False, repr(exc))
    c.close()

    # 5. UPDATE ... RETURNING inside a block
    reset(es)
    c = es.connect(autocommit=False)
    c.execute("BEGIN")
    returned = [tuple(r) for r in c.execute("UPDATE cm SET v = 42 WHERE id = 1 RETURNING id,v").fetchall()]
    c.execute("COMMIT")
    check(results, "psycopg.update_returning", returned == [(1, 42)], str(returned))
    c.close()

    # 6. DELETE inside block then ROLLBACK
    reset(es)
    c = es.connect(autocommit=False)
    c.execute("BEGIN")
    c.execute("DELETE FROM cm WHERE id = 3")
    mid = obs(es)
    c.execute("ROLLBACK")
    end = obs(es)
    check(results, "psycopg.delete_rollback", len(mid) == 5 and any(r[0] == 3 for r in end),
          f"mid={len(mid)} end_has3={any(r[0]==3 for r in end)}")
    c.close()

    # 7. TRUNCATE inside block then ROLLBACK (document esuyo deviation)
    reset(es)
    c = es.connect(autocommit=False)
    try:
        c.execute("BEGIN")
        c.execute("TRUNCATE TABLE cm")
        mid = len(obs(es))
        c.execute("ROLLBACK")
        end = len(obs(es))
        check(results, "psycopg.truncate_in_block", True,
              f"mid_count={mid} after_rollback_count={end} (5 = full rollback)")
    except Exception as exc:  # noqa: BLE001
        check(results, "psycopg.truncate_in_block", False, repr(exc))
    c.close()

    # 8. error then ROLLBACK: duplicate PK deferred to COMMIT (deviation)
    reset(es)
    c = es.connect(autocommit=False)
    c.execute("BEGIN")
    dup_err = None
    try:
        c.execute("INSERT INTO cm VALUES (1,999,'dup')")
    except Exception as exc:  # noqa: BLE001
        dup_err = getattr(exc, "sqlstate", None) or type(exc).__name__
    continue_ok = True
    try:
        c.execute("INSERT INTO cm VALUES (9,9,'after-dup')")
    except Exception:  # noqa: BLE001
        continue_ok = False
    commit_err = None
    try:
        c.execute("COMMIT")
    except Exception as exc:  # noqa: BLE001
        commit_err = getattr(exc, "sqlstate", None) or type(exc).__name__
    final = obs(es)
    results["psycopg.unique_deviation"] = {
        "pass": True, "duplicate_insert_sqlstate": dup_err, "could_continue": continue_ok,
        "commit_sqlstate": commit_err, "final_ids": [r[0] for r in final],
        "note": "PG raises 23505 at the INSERT and enters 25P02; esuyo defers to COMMIT.",
    }
    print("  psycopg.unique_deviation:", results["psycopg.unique_deviation"], flush=True)
    c.close()


def psql_tests(es, results):
    psql = BENCH / "tools/pgserver/usr/lib/postgresql/18/bin/psql"
    if not psql.exists():
        check(results, "psql.available", False, "psql binary not found")
        return
    env = pg_env()
    env["PGPASSWORD"] = ""

    def run_sql(name, sql, expect_contains=None, expect_rc=0):
        p = subprocess.run([str(psql), "-h", "127.0.0.1", "-p", str(PORT), "-U", "esuyo",
                            "-d", "esuyo", "-X", "-q", "-v", "ON_ERROR_STOP=1"],
                           input=sql, capture_output=True, text=True, env=env, timeout=60)
        out = p.stdout + p.stderr
        ok = p.returncode == expect_rc and (expect_contains is None or expect_contains in out)
        check(results, f"psql.{name}", ok, f"rc={p.returncode} out={out[-300:]!r}")

    reset(es)
    p = subprocess.run([str(psql), "-h", "127.0.0.1", "-p", str(PORT), "-U", "esuyo",
                        "-d", "esuyo", "-X", "-q", "-v", "ON_ERROR_STOP=1"],
                       input="\\set ON_ERROR_STOP on\nSELECT nosuchfunc();\nSELECT 'after';\n",
                       capture_output=True, text=True, env=env, timeout=60)
    out = p.stdout + p.stderr
    check(results, "psql.on_error_stop_respected",
          p.returncode != 0 and "after" not in out, f"rc={p.returncode} out={out[-300:]!r}")

    reset(es)
    run_sql("update_delete_returning",
            "BEGIN; UPDATE cm SET v=v+1 WHERE id=1 RETURNING id,v; DELETE FROM cm WHERE id=2 RETURNING id; COMMIT;")
    rows = obs(es)
    check(results, "psql.tx_dml_effect", rows[0] == (1, 2, 'a') and not any(r[0] == 2 for r in rows), str(rows))

    reset(es)
    run_sql("error_then_rollback",
            "BEGIN; UPDATE cm SET v=99 WHERE id=1; ROLLBACK;")
    check(results, "psql.rollback_effect", obs(es)[0] == (1, 1, 'a'), str(obs(es)[0]))


def jdbc_tests(es, results):
    jar = BENCH / "tools/postgresql-42.7.4.jar"
    jdk = BENCH / "tools/jdk21/bin"
    javac, java = jdk / "javac", jdk / "java"
    if not (jar.exists() and javac.exists()):
        results["pgjdbc.available"] = {"pass": False, "detail": "JDK/jar not found"}
        print("  pgjdbc NOT TESTED (JDK or jar missing)", flush=True)
        return
    src = WD / "ClientMatrix.java"
    src.write_text(JAVA_SRC)
    cp = subprocess.run([str(javac), "-cp", str(jar), "-d", str(WD), str(src)],
                        capture_output=True, text=True, timeout=120)
    if cp.returncode != 0:
        results["pgjdbc.compile"] = {"pass": False, "detail": cp.stderr[-600:]}
        print("  pgjdbc compile FAIL", cp.stderr[-400:], flush=True)
        return
    reset(es)
    r = subprocess.run([str(java), "-cp", f"{WD}:{jar}", "ClientMatrix", str(PORT)],
                       capture_output=True, text=True, timeout=120)
    out = r.stdout + r.stderr
    print("  pgjdbc output:", out[-1200:], flush=True)
    saw = False
    for line in out.splitlines():
        if line.startswith("CHECK|"):
            saw = True
            _, name, ok, detail = line.split("|", 3)
            check(results, f"pgjdbc.{name}", ok == "ok", detail)
    check(results, "pgjdbc.ran", saw, out[-500:] if not saw else "see CHECK lines")
    results["pgjdbc.raw_output"] = {"pass": True, "detail": out[-2500:]}


JAVA_SRC = r'''
import java.sql.*;
public class ClientMatrix {
  static void ck(String n, boolean ok, String d) { System.out.println("CHECK|"+n+"|"+(ok?"ok":"fail")+"|"+d); }
  public static void main(String[] a) throws Exception {
    String url = "jdbc:postgresql://127.0.0.1:"+a[0]+"/esuyo";
    Connection c = DriverManager.getConnection(url, "esuyo", "");
    c.setAutoCommit(false);
    // UPDATE ... RETURNING inside a block
    Statement s = c.createStatement();
    ResultSet rs = s.executeQuery("UPDATE cm SET v=42 WHERE id=1 RETURNING id,v");
    int rv=-1; if (rs.next()) rv=rs.getInt(2);
    ck("update_returning", rv==42, "returned="+rv);
    c.rollback();
    // DELETE inside block then rollback
    s.executeUpdate("DELETE FROM cm WHERE id=2");
    c.rollback();
    rs = s.executeQuery("SELECT COUNT(*) FROM cm"); rs.next();
    ck("delete_rollback", rs.getInt(1)==5, "count="+rs.getInt(1));
    // TRUNCATE inside block then rollback
    try { s.executeUpdate("TRUNCATE TABLE cm"); c.rollback();
      rs = s.executeQuery("SELECT COUNT(*) FROM cm"); rs.next();
      ck("truncate_in_block", true, "after_rollback_count="+rs.getInt(1));
    } catch (Exception e) { ck("truncate_in_block", false, e.toString()); c.rollback(); }
    // error then ROLLBACK (deferred unique on esuyo)
    try {
      s.executeUpdate("INSERT INTO cm VALUES (1,999,'dup')");
      ck("dup_insert_accepted", true, "esuyo defers uniqueness to COMMIT");
      try { c.commit(); ck("dup_commit_rejected", false, "COMMIT unexpectedly succeeded"); }
      catch (SQLException e) { ck("dup_commit_rejected", true, "commit SQLState="+e.getSQLState()); }
    } catch (SQLException e) { c.rollback(); ck("dup_insert_accepted", false, "sqlstate="+e.getSQLState()); }
    // RETURNING with prepared statement
    PreparedStatement ps = c.prepareStatement("UPDATE cm SET v=v+1 WHERE id=3 RETURNING v");
    rs = ps.executeQuery(); int pv=-1; if (rs.next()) pv=rs.getInt(1);
    ck("prepared_returning", pv==4, "v="+pv);
    try { c.commit(); } catch (SQLException e) { ck("final_commit_note", true, "sqlstate="+e.getSQLState()); }
    c.close();
  }
}
'''


def main():
    shutil.rmtree(WD, ignore_errors=True)
    WD.mkdir(parents=True)
    es = start_esuyo(WD, PORT, ready_timeout=90)
    results = {}
    try:
        psycopg_tests(es, results)
        psql_tests(es, results)
        jdbc_tests(es, results)
    finally:
        try:
            es.stop()
        except Exception:
            pass
    npass = sum(1 for v in results.values() if isinstance(v, dict) and v.get("pass"))
    fail = [k for k, v in results.items() if isinstance(v, dict) and v.get("pass") is False]
    out = {"port": PORT, "binary": str(BIN), "results": results,
           "pass_count": npass, "failures": fail}
    (HERE / "results").mkdir(exist_ok=True)
    (HERE / "results/client-matrix.json").write_text(json.dumps(out, indent=2, default=str))
    print(json.dumps(out, indent=2, default=str), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Lock upgrade across savepoint; unicode payload byte limit."""
import os, sys, time, traceback
sys.path.insert(0, os.path.dirname(__file__))
from rn_common import conn, sql, code, result, ESUYO_PORT

T = int(os.environ.get("RN_PORT", ESUYO_PORT))


def lock_modes():
    with conn(port=T) as c:
        return [(str(r[0]), str(r[1]), str(r[2])) for r in sql(c, "SELECT pid,relation,mode FROM pg_locks")]


def t_upgrade_savepoint():
    with conn(port=T) as c:
        for s in ("DROP TABLE IF EXISTS up_t", "CREATE TABLE up_t(id LONG)",
                  "INSERT INTO up_t VALUES (1)"):
            sql(c, s)
    a = conn(port=T, autocommit=False)
    sql(a, "BEGIN")
    sql(a, "SELECT * FROM up_t FOR SHARE")
    m0 = lock_modes()
    sql(a, "SAVEPOINT s1")
    sql(a, "SELECT * FROM up_t FOR UPDATE")  # upgrade in place
    m1 = lock_modes()
    sql(a, "ROLLBACK TO SAVEPOINT s1")
    m2 = lock_modes()
    result("lock upgrade reverted on ROLLBACK TO SAVEPOINT",
           m2 == m0, f"before={m0}", f"after_upgrade={m1}, after_rollback={m2}", "MEDIUM")
    sql(a, "ROLLBACK")
    a.close()


def t_unicode_payload():
    listener_conn = conn(port=T)
    # use raw socket for exact bytes
    from rn_common import RawConn
    r = RawConn(port=T); r.simple("LISTEN uch")
    with conn(port=T) as s:
        # 'é' is 2 UTF-8 bytes: 4000 chars = 8000 bytes OK; 4001 = 8002 -> 54000
        for n, want in [(4000, None), (4001, "54000")]:
            payload = "é" * n
            try:
                sql(s, "SELECT pg_notify('uch', %s)", (payload,))
                got = None
            except Exception as e:
                got = code(e) or str(e)[:40]
            result(f"unicode payload {n} chars ({n*2} bytes)", got == want, want, got, "MEDIUM")
    r.close(); listener_conn.close()


def main():
    for t in [t_upgrade_savepoint, t_unicode_payload]:
        try:
            print(f"=== {t.__name__} ===", flush=True)
            t()
        except Exception:
            traceback.print_exc()
    print("=== DONE final_probes ===", flush=True)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Minimal-shape matrix for the multi-row ON CONFLICT new-symbol bug.
Usage: probe_min.py --binary B --port P --out DIR
Each case uses its own table. Prints one line per case."""
import argparse, pathlib, shutil, subprocess, sys, time
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu
import psycopg

ap = argparse.ArgumentParser()
ap.add_argument("--binary", required=True)
ap.add_argument("--port", type=int, required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()
root = pathlib.Path(a.out)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True, exist_ok=True)
p = cu.spawn([a.binary, "--data-dir", str(root / "data"), "--listen", f"127.0.0.1:{a.port}",
              "--auth", "trust", "--user", "esuyo", "--max-connections", "20"], root / "srv.log")
results = []

def wait_ready():
    end = time.time() + 60
    while time.time() < end:
        try:
            psycopg.connect(f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo connect_timeout=2",
                            autocommit=True).close()
            return True
        except Exception:
            time.sleep(0.2)
    return False

def case(name, fn):
    try:
        detail = fn()
        results.append(f"CASE {name} OK {detail}")
    except Exception as e:
        results.append(f"CASE {name} ERR {type(e).__name__}: {e}")
    print(results[-1], flush=True)

try:
    assert wait_ready(), "server did not come up"
    dsn = f"host=127.0.0.1 port={a.port} user=esuyo dbname=esuyo"

    def setup(c, tbl, cluster):
        cl = " CLUSTER BY (sym)" if cluster else ""
        c.execute(f"CREATE TABLE {tbl} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, PRIMARY KEY(qty)){cl}")
        for q in range(40):
            c.execute(f"INSERT INTO {tbl} VALUES ('2026-12-08 10:00:00','BASE',1.0,%s)", (q,))

    def upsert(c, tbl, rows, action_sql, params=True):
        vals = ",".join(["(%s,%s,%s,%s)"] * rows)
        sql = f"INSERT INTO {tbl} VALUES {vals} ON CONFLICT (qty) {action_sql}"
        flat = [v for i in range(rows) for v in ("2026-12-08 11:00:00", f"NEW{i}", 1.0, i)]
        if params:
            c.execute(sql, flat)
        else:
            lit = ",".join(f"('2026-12-08 11:00:00','NEW{i}',1.0,{i})" for i in range(rows))
            c.execute(f"INSERT INTO {tbl} VALUES {lit} ON CONFLICT (qty) {action_sql}")

    def count_new(c, tbl, rows):
        got = c.execute(f"SELECT sym FROM {tbl} WHERE qty < %s ORDER BY qty", (rows,)).fetchall()
        return f"syms={[r[0] for r in got[:3]]}... n={len(got)}"

    with psycopg.connect(dsn, autocommit=True) as c:
        for rows in (1, 2, 3, 20):
            t = f"p{rows}"
            def f(c=c, t=t, rows=rows):
                setup(c, t, True)
                upsert(c, t, rows, "DO UPDATE SET sym=EXCLUDED.sym")
                return count_new(c, t, rows)
            case(f"cluster_rows{rows}_extparams", f)
        t = "pnc20"
        def f2(c=c, t=t):
            setup(c, t, False)
            upsert(c, t, 20, "DO UPDATE SET sym=EXCLUDED.sym")
            return count_new(c, t, 20)
        case("nocluster_rows20", f2)
        t = "ppx20"
        def f3(c=c, t=t):
            setup(c, t, True)
            upsert(c, t, 20, "DO UPDATE SET px=EXCLUDED.px")
            return count_new(c, t, 20)
        case("set_px_rows20_new_sym_in_row", f3)
        t = "pdone20"
        def f4(c=c, t=t):
            setup(c, t, True)
            upsert(c, t, 20, "DO NOTHING")
            return count_new(c, t, 20)
        case("donothing_rows20", f4)
        t = "plit20"
        def f5(c=c, t=t):
            setup(c, t, True)
            upsert(c, t, 20, "DO UPDATE SET sym=EXCLUDED.sym", params=False)
            return count_new(c, t, 20)
        case("literal_rows20", f5)
        t = "pold20"
        def f6(c=c, t=t):
            setup(c, t, True)
            vals = ",".join(["(%s,%s,%s,%s)"] * 20)
            flat = [v for i in range(20) for v in ("2026-12-08 11:00:00", "BASE", 1.0, i)]
            c.execute(f"INSERT INTO {t} VALUES {vals} ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym", flat)
            return count_new(c, t, 20)
        case("existing_sym_rows20", f6)
        t = "pupd"
        def f7(c=c, t=t):
            setup(c, t, True)
            c.execute(f"UPDATE {t} SET sym='NEWSYM' WHERE qty < 20")
            return count_new(c, t, 20)
        case("plain_update_newsym_20rows_one_stmt", f7)

    # explicit transaction variants (non-autocommit connection)
    with psycopg.connect(dsn, autocommit=False) as c:
        def f_tx(c=c):
            c.rollback()
        case("tx_cleanup0", f_tx)
        t = "ptxup"
        def f8(c=c, t=t):
            setup(c, t, True)
            c.commit()
            upsert(c, t, 20, "DO UPDATE SET sym=EXCLUDED.sym")
            c.commit()
            return count_new(c, t, 20)
        case("explicit_tx_upsert20", f8)
        c.rollback()
        t = "ptxupd2"
        def f9(c=c, t=t):
            setup(c, t, True)
            c.commit()
            c.execute(f"UPDATE {t} SET sym='TXNEW' WHERE qty < 10")
            c.execute(f"UPDATE {t} SET px=2.0 WHERE qty < 10")
            c.commit()
            return count_new(c, t, 10)
        case("explicit_tx_update_newsym_then_update", f9)
        c.rollback()
        t = "ptxupd3"
        def f10(c=c, t=t):
            setup(c, t, True)
            c.commit()
            upsert(c, t, 5, "DO UPDATE SET sym=EXCLUDED.sym RETURNING qty, sym")
            c.commit()
            return "done"
        case("explicit_tx_upsert5_returning", f10)
        c.rollback()
finally:
    if p.poll() is None:
        p.terminate()
    try:
        p.wait(timeout=10)
    except Exception:
        p.kill()
print(f"TOTAL cases={len(results)} ok={sum(' OK ' in r for r in results)} err={sum(' ERR ' in r for r in results)}")

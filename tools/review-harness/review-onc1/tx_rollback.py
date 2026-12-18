#!/usr/bin/env python3
"""Focused SAVEPOINT/ROLLBACK-TO test for upserts inside an explicit tx.

Runs the same scripted transaction on two binaries and prints the committed
row set.  Used to classify the ktx FINAL mismatch found by diff_pg.py as
pre-existing or introduced by onc1.

Usage: tx_rollback.py --fixed BIN --pristine BIN --port P --out DIR
"""
import argparse
import pathlib
import shutil
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import psycopg
import rutil as ru

ap = argparse.ArgumentParser()
ap.add_argument("--fixed", required=True)
ap.add_argument("--pristine", required=True)
ap.add_argument("--port", type=int, required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()
root = pathlib.Path(a.out)
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True, exist_ok=True)


def run(binary, port, tag):
    p = ru.spawn([binary, "--data-dir", str(root / tag), "--listen", f"127.0.0.1:{port}",
                  "--auth", "trust", "--user", "esuyo", "--max-connections", "10"],
                 root / f"{tag}.log")
    out = {}
    try:
        if not ru.wait_conn(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                            import_psycopg=psycopg):
            return out
        with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                             autocommit=True) as c:
            c.execute("CREATE TABLE kt (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, "
                      "PRIMARY KEY(qty))")
            c.execute("INSERT INTO kt VALUES ('2026-12-08 10:00:00','BASE',1.0,0)")
            # Repeat on one connection: the diff harness saw the rollback
            # only fail for staged UPSERT inserts, not plain INSERTs.
            for it in range(4):
                base = it * 100
                ops = [
                    "BEGIN",
                    "INSERT INTO kt VALUES ('2026-12-08 11:00:00'," +
                    f"'U{it}NEW0',1.0,0) ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym",
                    f"SAVEPOINT s{it}",
                    "INSERT INTO kt VALUES ('2026-12-08 11:00:00'," +
                    f"'U{it}NEW1',1.0,{base+500}) "
                    "ON CONFLICT (qty) DO UPDATE SET sym=EXCLUDED.sym RETURNING qty, sym",
                    f"ROLLBACK TO s{it}",
                    "INSERT INTO kt VALUES ('2026-12-08 11:00:00'," +
                    f"'U{it}NEW2',1.0,{base+600})",
                    "COMMIT",
                ]
                for i, sql in enumerate(ops):
                    try:
                        cur = c.execute(sql)
                        if "RETURNING" in sql:
                            cur.fetchall()
                        out[f"it{it}_op{i}"] = ("OK", cur.rowcount)
                    except Exception as e:
                        out[f"it{it}_op{i}"] = ("ERR", getattr(e, "sqlstate", None),
                                                str(e)[:120])
            out["FINAL"] = ru.dump_table(c, "SELECT qty, sym FROM kt ORDER BY qty")
    finally:
        ru.terminate(p)
    return out


f = run(a.fixed, a.port, "fixed")
p = run(a.pristine, a.port + 1, "pristine")
ru.log(f"TX_FIXED {f}")
ru.log(f"TX_PRISTINE {p}")
same = f.get("FINAL") == p.get("FINAL")
ru.log(f"TX_COMPARISON final_same={same}")
ru.log("RESULT " + ("PASS" if same else "FAIL_PREEXISTING_OR_BRANCH"))
with open(root / "result.txt", "w", encoding="utf-8") as fh:
    fh.write(f"fixed={f}\npristine={p}\nfinal_same={same}\n")
sys.exit(0)

#!/usr/bin/env python3
"""Adversarial division-by-zero deferral campaign (review round 7).

Goal: defeat the per-row fallback.  Every shape either (a) has a zero
divisor in a row the final result discards (PG returns a value), or
(b) has a zero divisor in an output row (PG must raise 22012).  Also
covers chunk boundaries, join/FILTER/HAVING/window/subquery/CTE,
prepared statements, UPDATE/DELETE and error-text parity.

Usage:
  div_attack7.py esuyo <bin> <port> <out>
  div_attack7.py pg    <dsn>  <out>
"""
import math
import struct
import subprocess
import sys
import time

import psycopg

ES_ONLY = set()
QUERIES = []


def q(tag, sql, es_only=False):
    QUERIES.append((tag, sql))
    if es_only:
        ES_ONLY.add(tag)


# --- guarded / short-circuit shapes -----------------------------------------
q("w.where_bne0", "SELECT id, a/b FROM p WHERE b <> 0 ORDER BY id")
q("w.where_id1", "SELECT a/b FROM p WHERE id = 1")
q("w.where_id2_zero", "SELECT a/b FROM p WHERE id = 2")
q("w.count_bne0", "SELECT count(*) FROM p WHERE b <> 0")
q("w.and_guard", "SELECT count(*) FROM p WHERE b <> 0 AND a/b > 1")
q("w.or_guard", "SELECT count(*) FROM p WHERE b = 0 OR a/b > 1")
q("w.or_guard2", "SELECT count(*) FROM p WHERE b <> 0 OR a/b > 1")
q("w.not_and", "SELECT count(*) FROM p WHERE NOT (b = 0 AND a/b > 1)")
q("c.case_guard", "SELECT id, CASE WHEN b <> 0 THEN a/b ELSE NULL END FROM p ORDER BY id")
q("c.case_nested", "SELECT id, CASE WHEN b <> 0 THEN CASE WHEN a <> 0 THEN a/b ELSE 0 END ELSE -1 END FROM p ORDER BY id")
q("c.case_else_div", "SELECT id, CASE WHEN b <> 0 THEN 1 ELSE a/b END FROM p ORDER BY id")
q("c.coalesce_lazy", "SELECT id, coalesce(a, a/b) FROM p ORDER BY id")
q("c.coalesce_first", "SELECT id, coalesce(a/b, 0) FROM p WHERE b <> 0 ORDER BY id")
q("c.coalesce_div2nd_out", "SELECT id, coalesce(NULL::float8, a/b) FROM p ORDER BY id")
q("c.nullif", "SELECT id, a/NULLIF(b,0) FROM p ORDER BY id")
q("c.nullif_nested", "SELECT id, a/NULLIF(b/NULLIF(b,0),0) FROM p ORDER BY id")

# --- aggregate FILTER / GROUP BY / HAVING -----------------------------------
q("a.filter_arg", "SELECT sum(a/b) FILTER (WHERE b <> 0) FROM p")
q("a.filter_arg_id1", "SELECT sum(a/b) FILTER (WHERE id = 1) FROM p")
q("a.filter_pred_div", "SELECT sum(a) FILTER (WHERE a/b > 1) FROM p")
q("a.count_filter_div", "SELECT count(a/b) FILTER (WHERE b <> 0) FROM p")
q("a.filter_zero_kept", "SELECT sum(a/b) FILTER (WHERE b = 0) FROM p")
q("a.having_div", "SELECT grp, count(*) FROM p GROUP BY grp HAVING sum(a/b) > 0 ORDER BY grp")
q("a.having_div_guard", "SELECT grp, count(*) FROM p GROUP BY grp HAVING sum(CASE WHEN b<>0 THEN a/b ELSE 0 END) > 0 ORDER BY grp")
q("a.groupby_key_div", "SELECT a/b AS k, count(*) FROM p WHERE b <> 0 GROUP BY k ORDER BY k")
q("a.groupby_key_div_all", "SELECT a/b AS k, count(*) FROM p GROUP BY k ORDER BY k")
q("a.orderby_div_filtered", "SELECT id FROM p WHERE b <> 0 ORDER BY a/b")
q("a.distinct_div_filtered", "SELECT DISTINCT a/b FROM p WHERE b <> 0 ORDER BY 1")

# --- JOIN ON / join key ------------------------------------------------------
q("j.on_and", "SELECT count(*) FROM p JOIN q ON p.id = q.id AND p.a/p.b > 1")
q("j.on_guard", "SELECT count(*) FROM p JOIN q ON p.id = q.id AND (p.b <> 0 AND p.a/p.b > 1)")
q("j.on_key_div", "SELECT count(*) FROM p JOIN q ON p.a/p.b = q.x")
q("j.on_key_div_where", "SELECT count(*) FROM p JOIN q ON p.a/q.x > 1 WHERE p.id = 1")
q("j.on_filtered_sub", "SELECT count(*) FROM (SELECT * FROM p WHERE b <> 0) p JOIN q ON p.id = q.id AND p.a/p.b > 1")

# --- subquery / CTE ----------------------------------------------------------
q("s.sub_outer_filter", "SELECT k FROM (SELECT id, a/b AS k FROM p) t WHERE id = 1")
q("s.sub_outer_filter_zero", "SELECT k FROM (SELECT id, a/b AS k FROM p) t WHERE id = 2")
q("s.sub_flatten_guard", "SELECT k FROM (SELECT id, a/b AS k FROM p WHERE b <> 0) t WHERE id = 1")
q("s.cte_outer_filter", "WITH t AS (SELECT id, a/b AS k FROM p) SELECT k FROM t WHERE id = 1")
q("s.cte_guard", "WITH t AS (SELECT id, a/b AS k FROM p WHERE b <> 0) SELECT k FROM t")

# --- windows ----------------------------------------------------------------
q("win.arg_filtered", "SELECT id, sum(a/b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM p WHERE b <> 0 ORDER BY id")
q("win.arg_all", "SELECT id, sum(a/b) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM p ORDER BY id")
q("win.partition_div", "SELECT id, sum(1.0) OVER (PARTITION BY CASE WHEN b=0 THEN 0 ELSE 1 END ORDER BY id) FROM p ORDER BY id")
q("win.orderby_div_filtered", "SELECT id, row_number() OVER (ORDER BY a/b) FROM p WHERE b <> 0 ORDER BY id")
q("win.peer_zero", "SELECT id, sum(1.0) OVER (ORDER BY a/b RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM p WHERE b <> 0 ORDER BY id")

# --- nested division / arithmetic -------------------------------------------
q("n.nested_guard", "SELECT id, a/(b/CASE WHEN b<>0 THEN 1 ELSE 1 END) FROM p WHERE b <> 0 ORDER BY id")
q("n.nested_inner_zero", "SELECT id, a/(b/c) FROM p2 ORDER BY id")
q("n.nested_inner_guard", "SELECT id, a/(b/NULLIF(c,0)) FROM p2 ORDER BY id")
q("n.div_in_mul", "SELECT id, (a/b) * 2 FROM p WHERE b <> 0 ORDER BY id")
q("n.mul_zero_div", "SELECT id, (a*0)/b FROM p WHERE b <> 0 ORDER BY id")

# --- DML ---------------------------------------------------------------------
q("d.insert_filtered", "INSERT INTO dst SELECT id, a/b FROM p WHERE b <> 0")
q("d.insert_all", "INSERT INTO dst SELECT id, a/b FROM p")
q("d.update_set_guard", "UPDATE dst SET v = a/b FROM p WHERE dst.id = p.id AND p.b <> 0")
q("d.update_set_all", "UPDATE dst SET v = a/b FROM p WHERE dst.id = p.id")
q("d.delete_where_div", "DELETE FROM dst WHERE id IN (SELECT id FROM p WHERE a/b > 1)")
q("d.delete_where_guard", "DELETE FROM dst WHERE id IN (SELECT id FROM p WHERE b <> 0 AND a/b > 1)")

# --- LIMIT / discard ---------------------------------------------------------
q("l.limit1_first_zero", "SELECT a/b FROM pz LIMIT 1")
q("l.limit1_skip_zero", "SELECT a/b FROM pz OFFSET 1 LIMIT 1")
q("l.limit_after_zero", "SELECT id FROM p WHERE b <> 0 ORDER BY a/b DESC LIMIT 1")

# --- big table / chunk boundary ----------------------------------------------
q("big.filter_lastchunk", "SELECT count(*) FROM big WHERE b <> 0 AND a/b > 1")
q("big.scan_guard", "SELECT sum(a/b) FROM big WHERE b <> 0")
q("big.row_last_zero", "SELECT a/b FROM big WHERE id = 199999")
q("big.row_last_safe", "SELECT a/b FROM big WHERE id = 199998")
q("big.limit_lastchunk", "SELECT a/b FROM big OFFSET 199998 LIMIT 1")

# --- prepared / extended protocol --------------------------------------------
q("prep.sql_prepare", "PREPARE ps1 AS SELECT a/b FROM p WHERE b <> $1")
q("prep.sql_exec", "EXECUTE ps1(0)")
q("prep.sql_exec_zero_first", "EXECUTE ps1(2)")
q("prep.sql_deallocate", "DEALLOCATE ps1")

# --- error text / SQLSTATE, direct -------------------------------------------
q("e.div_zero_float", "SELECT 1.0::float8 / 0.0::float8")
q("e.div_zero_int", "SELECT 1 / 0")
q("e.div_zero_numeric", "SELECT 1::numeric / 0::numeric")
q("e.zero_zero_float", "SELECT 0.0::float8 / 0.0::float8")
q("e.nan_zero", "SELECT 'NaN'::float8 / 0.0::float8")

# --- numeric table -----------------------------------------------------------
q("num.where_id1", "SELECT a/b FROM nn WHERE id = 1")
q("num.where_guard", "SELECT id, a/b FROM nn WHERE b <> 0 ORDER BY id")
q("num.sum_guard", "SELECT sum(a/b) FROM nn WHERE b <> 0")
q("num.filter", "SELECT sum(a/b) FILTER (WHERE b <> 0) FROM nn")

# --- esuyo-only extension (SAMPLE BY) ---------------------------------------
q("es.sample_guard", "SELECT ts, sum(a/b) FROM sb WHERE b <> 0 SAMPLE BY 1h ORDER BY ts", es_only=True)
q("es.sample_all", "SELECT ts, sum(a/b) FROM sb SAMPLE BY 1h ORDER BY ts", es_only=True)


def enc(v):
    if v is None:
        return "N"
    if isinstance(v, bool):
        return "T" if v else "F"
    if isinstance(v, int):
        return "I" + str(v)
    if isinstance(v, float):
        if math.isnan(v):
            return "NaN"
        if math.isinf(v):
            return "Inf" if v > 0 else "-Inf"
        if v == 0.0 and math.copysign(1.0, v) < 0:
            return "-0"
        return "F" + struct.pack(">d", v).hex()
    return "S" + str(v)


def run(cur, sql, tag):
    try:
        cur.execute(sql)
        try:
            rows = cur.fetchall()
        except Exception:
            return "OK" if sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE", "PREPARE", "EXECUTE", "DEALLOCATE")) else ""
        return ";".join("|".join(enc(c) for c in r) for r in rows)
    except Exception as e:
        state = getattr(e, "sqlstate", None) or type(e).__name__
        msg = str(e).replace("\n", " ")[:160]
        return "ERR:%s:%s" % (state, msg)


def setup(cur):
    cur.execute("DROP TABLE IF EXISTS p")
    cur.execute("CREATE TABLE p(id int, a float8, b float8, c float8, grp int)")
    cur.execute("INSERT INTO p VALUES "
                "(1,10,2,2,1),(2,9,0,1,1),(3,'NaN'::float8,0,1,2),(4,NULL,0,1,2),"
                "(5,'Infinity'::float8,3,3,1),(6,-8,0,0,2),(7,4,-2,2,1)")
    cur.execute("DROP TABLE IF EXISTS p2")
    cur.execute("CREATE TABLE p2(id int, a float8, b float8, c float8)")
    cur.execute("INSERT INTO p2 VALUES (1,10,2,0),(2,9,2,1),(3,10,0,1)")
    cur.execute("DROP TABLE IF EXISTS q")
    cur.execute("CREATE TABLE q(id int, x float8)")
    cur.execute("INSERT INTO q VALUES (1,2),(2,0),(5,1),(6,-8)")
    cur.execute("DROP TABLE IF EXISTS nn")
    cur.execute("CREATE TABLE nn(id int, a numeric, b numeric)")
    cur.execute("INSERT INTO nn VALUES (1,10,2),(2,9,0),(3,NULL,0)")
    cur.execute("DROP TABLE IF EXISTS sb")
    cur.execute("CREATE TABLE sb(ts timestamp, a float8, b float8)")
    cur.execute("INSERT INTO sb VALUES ('2026-01-01 00:00',10,2),('2026-01-01 01:00',9,0),('2026-01-01 02:00',8,2)")
    cur.execute("DROP TABLE IF EXISTS pz")
    cur.execute("CREATE TABLE pz(id int, a float8, b float8)")
    cur.execute("INSERT INTO pz VALUES (1,10,0),(2,9,2),(3,8,2)")
    cur.execute("DROP TABLE IF EXISTS big")
    cur.execute("CREATE TABLE big(id int, a float8, b float8)")
    # 200k rows, one chunk-spanning table; the only zero divisor is the
    # very last row (id=199999), everything before it is safe.
    for start in range(0, 200000, 1000):
        vals = ",".join("(%d,%d,%d)" % (i, i + 1, 2) for i in range(start, min(start + 1000, 199999)))
        cur.execute("INSERT INTO big VALUES " + vals)
    cur.execute("INSERT INTO big VALUES (199999,1,0)")
    reset_dst(cur)


def reset_dst(cur):
    cur.execute("DROP TABLE IF EXISTS dst")
    cur.execute("CREATE TABLE dst(id int, v float8)")
    cur.execute("INSERT INTO dst VALUES (1,0),(2,0),(5,0)")


def main():
    mode = sys.argv[1]
    proc = None
    if mode == "esuyo":
        binary, port, out = sys.argv[2], int(sys.argv[3]), sys.argv[4]
        log = open("/dev/shm/dattack-%d.log" % port, "ab")
        proc = subprocess.Popen(
            [binary, "--data-dir", ":memory:", "--listen", "127.0.0.1:%d" % port,
             "--auth", "trust", "--user", "esuyo"],
            stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        dsn = "host=127.0.0.1 port=%d dbname=esuyo user=esuyo" % port
    else:
        dsn, out = sys.argv[2], sys.argv[3]
    try:
        conn = None
        for _ in range(300):
            try:
                conn = psycopg.connect(dsn, autocommit=True, connect_timeout=2)
                conn.cursor().execute("SELECT 1")
                break
            except Exception:
                if proc is None:
                    raise
                time.sleep(0.2)
        if conn is None:
            raise RuntimeError("server not ready")
        cur = conn.cursor()
        setup(cur)
        with open(out, "w") as f:
            for tag, sql in QUERIES:
                if tag.startswith("d."):
                    reset_dst(cur)
                res = run(cur, sql, tag)
                f.write("%s\t%s\t%s\n" % (tag, sql, res))
        print("WROTE %d -> %s" % (len(QUERIES), out))
    finally:
        if proc is not None:
            try:
                proc.terminate()
                proc.wait(timeout=10)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass


if __name__ == "__main__":
    main()

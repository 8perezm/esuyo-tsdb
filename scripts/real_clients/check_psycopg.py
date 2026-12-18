"""Real psycopg3 checks for the catalog/wire-type work (review-catalog2 N1/D7).

Run against a live server on PORT. Uses the type-introspection query from
psycopg's `_typeinfo.py` (the one that needed to_regtype), checks catalog
Describe type codes, and verifies binary decoding of conkey/indkey/client_addr.

    PYTHONPATH=$HOME/bench/pyclient python3 scripts/real_clients/check_psycopg.py PORT
"""
import sys
import psycopg

port = int(sys.argv[1])
base = f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo"
conn = psycopg.connect(base, autocommit=True)
cur = conn.cursor()

# N1: this is the exact query psycopg issues for a type outside its static
# registry; it used to fail with "unsupported SQL: function to_regtype".
cur.execute(
    "SELECT typname AS name, oid, typarray AS array_oid, "
    "oid::regtype::text AS regtype, typdelim AS delimiter "
    "FROM pg_type t WHERE t.oid = to_regtype(%(name)s) ORDER BY t.oid",
    {"name": "text"},
)
print("N1 to_regtype", cur.fetchone())

cur.execute("CREATE TABLE IF NOT EXISTS trades (ts TIMESTAMP, id LONG PRIMARY KEY, sym SYMBOL)")

# D7: cursor.description.type_code must be the catalog OID, not int8/varchar.
cur.execute("SELECT oid, relname, relhasindex, reltuples FROM pg_class LIMIT 1")
print("D7 pg_class description", [(d.name, d.type_code) for d in cur.description])

cur.execute("SELECT conkey, indkey FROM pg_constraint LEFT JOIN pg_index ON true LIMIT 1")
print("D7 conkey/indkey description", [(d.name, d.type_code) for d in cur.description])

cur.execute("SELECT client_addr FROM pg_stat_activity LIMIT 1")
print("D7 client_addr description", [(d.name, d.type_code) for d in cur.description])

# Deferred re-review items, expressed with the real psycopg client.
cur.execute("DROP TABLE IF EXISTS aggcheck")
cur.execute("CREATE TABLE aggcheck (v LONG)")
cur.execute("INSERT INTO aggcheck VALUES (1),(2),(3),(NULL)")
cur.execute("SELECT array_agg(v) FILTER (WHERE v>1) FROM aggcheck")
print("N8 array_agg FILTER", cur.fetchone()[0])  # expect {2,3}
cur.execute("SELECT json_agg(v ORDER BY v) FROM aggcheck")
print("N9 json_agg ORDER BY", cur.fetchone()[0])
cur.execute("SELECT jsonb_agg(v ORDER BY v DESC) FROM aggcheck")
print("N9 jsonb_agg ORDER BY DESC", cur.fetchone()[0])
cur.execute("SELECT array_agg(v ORDER BY v DESC) OVER () FROM aggcheck")
print("N9 array_agg ORDER BY OVER", [r[0] for r in cur.fetchall()])

cur.execute("DROP TABLE IF EXISTS rb")
cur.execute("CREATE TABLE rb (ts TIMESTAMP, v LONG)")
for stmt in (
    "BEGIN",
    "INSERT INTO rb VALUES ('2026-12-11 10:00:00',1),('2026-12-11 10:01:00',2)",
    "UPDATE rb SET v=9 WHERE v=1",
    "DELETE FROM rb WHERE v=2",
    "ROLLBACK",
):
    cur.execute(stmt)
cur.execute("SELECT n_tup_ins,n_tup_upd,n_tup_del,n_live_tup FROM pg_stat_user_tables WHERE relname='rb'")
print("N16 rolled-back stats", cur.fetchone())  # expect (2,1,1,0)

cur.execute("DROP TABLE IF EXISTS kr_renamed")
cur.execute("DROP TABLE IF EXISTS kr")
cur.execute("CREATE TABLE kr (id LONG PRIMARY KEY)")
cur.execute("ALTER TABLE kr RENAME TO kr_renamed")
cur.execute("SELECT conname FROM pg_constraint WHERE conrelid=(SELECT oid FROM pg_class WHERE relname='kr_renamed')")
print("N14 renamed constraint", cur.fetchone())  # expect kr_pkey

# N2/N3: exact pgjdbc-style _pg_expandarray projection SRF shape.
cur.execute("DROP TABLE IF EXISTS mcpk")
cur.execute("CREATE TABLE mcpk (ts TIMESTAMP, a LONG, b SYMBOL, PRIMARY KEY (a, b))")
cur.execute(
    "SELECT a.attname, (information_schema._pg_expandarray(i.indkey)).n AS KEY_SEQ "
    "FROM pg_class ct JOIN pg_attribute a ON (ct.oid=a.attrelid) "
    "JOIN pg_index i ON (a.attrelid=i.indrelid) "
    "WHERE ct.relname='mcpk' AND i.indisprimary ORDER BY 2"
)
print("N2 pgjdbc PK columns", cur.fetchall())  # expect [(a,1),(b,2)]

for typ in ("char", "int2vector", "int2[]", "oidvector", "oid[]", "inet"):
    cur.execute("SELECT oid,typelem FROM pg_type WHERE typname=%s", (typ,))
    print("ASYNCPG-TYPE", typ, cur.fetchone())

conn.close()
print("PSYCOPG DONE")

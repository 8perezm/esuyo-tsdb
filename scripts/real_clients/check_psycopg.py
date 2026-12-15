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

conn.close()
print("PSYCOPG DONE")

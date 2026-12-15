"""Real-psycopg probe of the client-introspection views.

Usage: PYTHONPATH=$HOME/bench/pyclient python3 psycopg_catalog_probe.py <port>

Creates a SERIAL table, exercises the simple and extended protocols, and
prints the rows the same way a real ORM / JDBC tool would read them.
"""
import sys

import psycopg

port = int(sys.argv[1])
dsn = f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo application_name=psycopg-probe"

with psycopg.connect(dsn, autocommit=True) as conn:
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE probe (id SERIAL, ts TIMESTAMP, px DOUBLE)")
        cur.execute(
            "INSERT INTO probe (ts, px) VALUES "
            "('2026-12-11 10:00:00', 1.5), ('2026-12-12 10:00:00', 2.5)"
        )
        # Simple protocol (no parameters).
        for title, sql in [
            ("tables", "SELECT table_name FROM information_schema.tables WHERE table_schema='public'"),
            ("columns", "SELECT column_name, data_type FROM information_schema.columns WHERE table_name='probe' ORDER BY ordinal_position"),
            ("sequences", "SELECT sequence_name, data_type, start_value FROM information_schema.sequences"),
            ("constraints", "SELECT constraint_type, count(*) FROM information_schema.table_constraints GROUP BY 1"),
            ("user_tables", "SELECT relname, n_live_tup, n_tup_ins FROM pg_stat_user_tables"),
            ("table_info", "SELECT designated_timestamp, partition_count FROM esuyo_table_info"),
            ("activity", "SELECT pid, usename, application_name, state FROM pg_stat_activity ORDER BY pid"),
            ("database", "SELECT datname, numbackends FROM pg_stat_database"),
        ]:
            cur.execute(sql)
            print(title, cur.fetchall())
        # Extended protocol (typed parameters) — same views, Describe types.
        cur.execute("SELECT pid FROM pg_stat_activity WHERE application_name = %s", ("psycopg-probe",))
        print("extended", cur.fetchall())

print("PSYCOPG CATALOG PROBE OK")

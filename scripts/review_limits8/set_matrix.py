#!/usr/bin/env python3
"""Exercise SET/RESET variants against a running (esuyo or PostgreSQL) server.

Usage:
  PYTHONPATH=$HOME/bench/pyclient python3 set_matrix.py "dsn" out.jsonl [label]

Emits one JSON object per probe: {name, form, sql, ok, sqlstate, msg, detail}.
"""
import json
import sys
import psycopg

DSN = sys.argv[1]
OUT = sys.argv[2]
LABEL = sys.argv[3] if len(sys.argv) > 3 else "server"

# (name, valid value) pairs. Values chosen to be valid in PostgreSQL 18.
NAMES = [
    ("application_name", "review_probe"),
    ("bytea_output", "hex"),
    ("client_encoding", "UTF8"),
    ("datestyle", "ISO"),
    ("DateStyle", "ISO"),                       # mixed case
    ("intervalstyle", "postgres"),
    ("timezone", "UTC"),
    ("TimeZone", "UTC"),
    ("search_path", "public"),
    ("statement_timeout", "1000"),
    ("lock_timeout", "1000"),
    ("idle_in_transaction_session_timeout", "1000"),
    ("idle_session_timeout", "1000"),
    ("standard_conforming_strings", "on"),
    ("extra_float_digits", "1"),
    ("default_transaction_isolation", "read committed"),
    ("transaction_isolation", "read committed"),
    ("default_transaction_read_only", "off"),
    ("transaction_read_only", "off"),
    ("default_transaction_deferrable", "off"),
    ("synchronous_commit", "on"),
    ("work_mem", "4096"),
    ("maintenance_work_mem", "10240"),
    ("temp_buffers", "1024"),
    ("enable_seqscan", "on"),
    ("enable_indexscan", "on"),
    ("enable_bitmapscan", "on"),
    ("enable_hashagg", "on"),
    ("enable_nestloop", "on"),
    ("enable_mergejoin", "on"),
    ("enable_material", "on"),
    ("jit", "on"),
    ("jit_above_cost", "100000"),
    ("plan_cache_mode", "auto"),
    ("row_security", "on"),
    ("random_page_cost", "4"),
    ("seq_page_cost", "1"),
    ("cpu_tuple_cost", "0.01"),
    ("effective_cache_size", "16384"),
    ("max_parallel_workers_per_gather", "2"),
    ("force_parallel_mode", "off"),
    ("parallel_setup_cost", "1000"),
    ("array_nulls", "on"),
    ("backslash_quote", "safe_encoding"),
    ("client_min_messages", "notice"),
    ("log_min_messages", "warning"),
    ("log_statement", "none"),
    ("xmloption", "content"),
    ("session_authorization", "esuyo"),
    ("role", "esuyo"),
    ("in_hot_standby", "off"),
    ("integer_datetimes", "on"),
    ("is_superuser", "on"),
    ("server_encoding", "UTF8"),
    ("server_version", "18.7"),
    ("server_version_num", "180007"),
    ("max_index_keys", "32"),
    ("port", "21300"),
    ("scram_iterations", "4096"),
    ("default_text_search_config", "pg_catalog.simple"),
    ("lc_messages", "C"),
    ("lc_monetary", "C"),
    ("lc_numeric", "C"),
    ("lc_time", "C"),
    ("myapp.custom", "hello"),                 # dotted custom name
    ("esuyo.consistency", "strong"),            # dotted custom name
    ("esuyo_query_memory_limit", "1048576"),    # the three settable knobs
    ("esuyo_result_memory_limit", "1048576"),
    ("esuyo_timestamp_precision", "6"),
    ("esuyo_repl_insecure_loopback", "on"),     # startup-only, should be refused
    ("esuyo_bogus_unknown", "1"),               # truly unknown esuyo name
    ("nosuchparam_xyz", "1"),                   # truly unknown
    ("date_style", "ISO"),                      # common alias
    ("extra_float_digits_alias", "1"),
]

FORMS = [
    ("eq",     lambda n, v: f"SET {n} = {v}"),
    ("to",     lambda n, v: f"SET {n} TO {v}"),
    ("local",  lambda n, v: f"SET LOCAL {n} = {v}"),
    ("session",lambda n, v: f"SET SESSION {n} = {v}"),
    ("reset",  lambda n, v: f"RESET {n}"),
    ("default",lambda n, v: f"SET {n} TO DEFAULT"),
]


def one(cur, form, sql, name):
    rec = {"label": LABEL, "name": name, "form": form, "sql": sql}
    try:
        cur.execute(sql)
        rec.update(ok=True, sqlstate=None, msg="")
    except Exception as e:
        rec.update(ok=False, sqlstate=getattr(e, "sqlstate", None), msg=str(e).strip()[:200])
    return rec


def main():
    out = open(OUT, "w")
    conn = psycopg.connect(DSN, autocommit=True)
    cur = conn.cursor()
    for name, val in NAMES:
        for form, fn in FORMS:
            sql = fn(name, val)
            out.write(json.dumps(one(cur, form, sql, name)) + "\n")
    # special forms
    specials = [
        ("time_zone", "SET TIME ZONE 'UTC'"),
        ("names", "SET NAMES 'UTF8'"),
        ("session_char", "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
        ("set_config", "SELECT set_config('work_mem','4096',false)"),
        ("set_config_unknown", "SELECT set_config('nosuchparam_xyz','1',false)"),
        ("quoted", 'SET "DateStyle" TO ISO'),
        ("quoted_mixed", 'SET "client_encoding" TO UTF8'),
        ("alter_role", "ALTER ROLE esuyo SET work_mem = '8192'"),
        ("alter_role_unknown", "ALTER ROLE esuyo SET nosuchparam_xyz = '1'"),
        ("set_role", "SET ROLE esuyo"),
        ("set_session_auth", "SET SESSION AUTHORIZATION esuyo"),
        ("show_unknown", "SHOW nosuchparam_xyz"),
        ("show_known", "SHOW application_name"),
    ]
    for name, sql in specials:
        out.write(json.dumps(one(cur, name, sql, name)) + "\n")
    conn.close()
    out.close()
    print("SET_MATRIX_DONE", LABEL, OUT)


if __name__ == "__main__":
    main()

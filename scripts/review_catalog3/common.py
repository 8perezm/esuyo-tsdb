"""Shared fixtures/helpers for the catalog round-3 real-client review.

Scripts take PORT (and optionally PG port) and run the SAME statements
against esuyo and PostgreSQL 18 so results can be diffed.
"""
import sys


def oneline(exc):
    s = str(exc).replace("\r", " ").replace("\n", " | ")
    return f"{type(exc).__name__}: {s[:300]}"


DROP_ORDER = [
    "rv_child", "rv_parent", "rv_pk2", "rv_pk3", "rv_nopk", "rv_types",
    "rv_copy", "rv_orm", "rv_sa", "rv_sa2", "rv_comp",
    "rv_interval_test", "rv_bytea_test", "rv_uniq_test", "rv_check_test",
]

SETUP_DDL = [
    'DROP TABLE IF EXISTS rv_child',
    'DROP TABLE IF EXISTS rv_parent',
    'DROP TABLE IF EXISTS rv_pk2',
    'DROP TABLE IF EXISTS rv_pk3',
    'DROP TABLE IF EXISTS rv_nopk',
    'DROP TABLE IF EXISTS rv_types',
    'DROP TABLE IF EXISTS rv_copy',
    'DROP TABLE IF EXISTS rv_orm',
    'DROP TABLE IF EXISTS "RvMixed"',
    'DROP TABLE IF EXISTS rv_sa',
    'DROP TABLE IF EXISTS rv_sa2',
    'DROP TABLE IF EXISTS rv_interval_test',
    'DROP TABLE IF EXISTS rv_bytea_test',
    'DROP TABLE IF EXISTS rv_uniq_test',
    'DROP TABLE IF EXISTS rv_check_test',
    'CREATE TABLE rv_pk2 (ts TIMESTAMP, a BIGINT, b TEXT, val DOUBLE PRECISION, PRIMARY KEY (a, b))',
    'CREATE TABLE rv_pk3 (x SMALLINT, y BIGINT, z TEXT, note TEXT, PRIMARY KEY (x, z, y))',
    'CREATE TABLE rv_nopk (id INT, note TEXT)',
    'CREATE TABLE "RvMixed" ("Id" BIGINT PRIMARY KEY, "MixedCol" TEXT, "Select" INT)',
    '''CREATE TABLE rv_types (
        id BIGINT PRIMARY KEY,
        c_small SMALLINT,
        c_int INT,
        c_big BIGINT,
        c_bool BOOLEAN,
        c_real REAL,
        c_dbl DOUBLE PRECISION,
        c_num NUMERIC,
        c_num2 NUMERIC(12,3),
        c_text TEXT,
        c_varchar VARCHAR(20),
        c_char CHAR(3),
        c_date DATE,
        c_time TIME,
        c_ts TIMESTAMP,
        c_tstz TIMESTAMPTZ,
        c_uuid UUID,
        c_json JSON,
        c_jsonb JSONB,
        c_arr TEXT[],
        c_iarr BIGINT[]
    )''',
    'CREATE TABLE rv_parent (id BIGINT PRIMARY KEY, code TEXT, n INT)',
    'CREATE TABLE rv_child (cid BIGINT PRIMARY KEY, pid BIGINT REFERENCES rv_parent(id), note TEXT)',
    'CREATE TABLE rv_copy (a BIGINT, b TEXT)',
    'CREATE TABLE rv_orm (id BIGINT, seq INT, name TEXT, amount NUMERIC(10,2), PRIMARY KEY (id, seq))',
    # Separate feature probes: each one is expected to work on PostgreSQL 18;
    # recording the error on esuyo is itself part of the review.
    'CREATE TABLE rv_interval_test (id BIGINT PRIMARY KEY, c_interval INTERVAL)',
    'CREATE TABLE rv_bytea_test (id BIGINT PRIMARY KEY, c_bytea BYTEA)',
    'CREATE TABLE rv_uniq_test (id BIGINT PRIMARY KEY, code TEXT UNIQUE)',
    'CREATE TABLE rv_check_test (id BIGINT PRIMARY KEY, n INT CHECK (n > 0))',
    'CREATE UNIQUE INDEX rv_child_cid_uidx ON rv_child (cid)',
    'CREATE INDEX rv_child_pid_idx ON rv_child (pid)',
]

TYPE_COLS = [
    "id", "c_small", "c_int", "c_big", "c_bool", "c_real", "c_dbl",
    "c_num", "c_num2", "c_text", "c_varchar", "c_char", "c_date",
    "c_time", "c_ts", "c_tstz", "c_uuid", "c_json",
    "c_jsonb", "c_arr", "c_iarr",
]


def setup_tables(execfn):
    """execfn(sql) executes one statement and raises on error."""
    for sql in SETUP_DDL:
        try:
            execfn(sql)
        except Exception as e:
            print(f"SETUP-ERR {sql[:60].replace(chr(10), ' ')} => {oneline(e)}")


def port_arg():
    return int(sys.argv[1])

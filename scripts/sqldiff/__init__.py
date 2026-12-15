"""Independent Python oracle + randomized differential harness for esuyo SQL.

The reference in :mod:`oracle` is written purely from PostgreSQL / kdb+
semantics as documented under ``docs/``.  It never calls the database.
The harness in :mod:`harness` drives a real ``esuyo-server`` over both
PostgreSQL wire protocols (simple text and extended/binary) with psycopg 3.
"""

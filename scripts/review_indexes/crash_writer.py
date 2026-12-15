#!/usr/bin/env python3
"""Child process: acknowledge inserts one by one, logging each ack."""
import sys
import time

import psycopg

port, progress, start, count = sys.argv[1:5]
start, count = int(start), int(count)
conn = psycopg.connect(f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo",
                       autocommit=True, connect_timeout=5)
with open(progress, "a") as f:
    for i in range(start, start + count):
        try:
            conn.execute(f"INSERT INTO t VALUES ({i}, {i*2})")
        except Exception:
            break
        f.write(f"{i}\n")
        f.flush()

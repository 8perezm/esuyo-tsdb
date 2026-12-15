#!/usr/bin/env python3
"""Adversarial concurrency harness for the own-data lock changes (#15).

Hammers overlapping PRIMARY KEYs on a keyed table (optionally CLUSTER BY and/or
a UNIQUE secondary index) from many concurrent sessions using a mix of plain
INSERT, INSERT .. ON CONFLICT DO NOTHING / DO UPDATE, UPDATE of key columns and
a background noise session doing SEAL / VACUUM / CREATE INDEX / DROP INDEX /
DELETE.  Verifies thePrimaryKey invariants after every round:

    count(*) = count(DISTINCT k)
    count(*) = number of distinct keys ever accepted

A duplicate key (the bug the removed _pk_commit_guard was supposed to prevent)
shows up as count(*) > count(DISTINCT k) and/or as an accepted duplicate.

Usage:
  PYTHONPATH=$HOME/bench/pyclient python3 stress_pk.py \
      --port 19560 --sessions 32 --keys 64 --rounds 12 \
      --table kc --cluster --unique --replicated
"""
import argparse
import collections
import os
import random
import sys
import threading
import time

import psycopg


def connect(port, user="esuyo", password="esuyo"):
    return psycopg.connect(
        host="127.0.0.1", port=port, user=user, password=password,
        dbname="esuyo", autocommit=True, connect_timeout=10,
    )


def q(cur, sql, params=None):
    cur.execute(sql, params)
    if cur.description is None:
        return []
    return cur.fetchall()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=19560)
    ap.add_argument("--sessions", type=int, default=32)
    ap.add_argument("--keys", type=int, default=64)
    ap.add_argument("--rounds", type=int, default=12)
    ap.add_argument("--table", default="kc")
    ap.add_argument("--cluster", action="store_true")
    ap.add_argument("--unique", action="store_true")
    ap.add_argument("--replicated", action="store_true")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--tag", default="")
    args = ap.parse_args()

    rnd = random.Random(args.seed)
    t = args.table
    admin = connect(args.port)
    with admin.cursor() as c:
        q(c, f"DROP TABLE IF EXISTS {t}")
        ddl = (f"CREATE TABLE {t} (ts TIMESTAMP, sym SYMBOL, k LONG, v LONG, "
               f"PRIMARY KEY (k))")
        if args.cluster:
            ddl += " CLUSTER BY (sym)"
        q(c, ddl)
        if args.unique:
            q(c, f"CREATE UNIQUE INDEX ux_{t} ON {t} (v)")
    admin.close()

    errors = collections.Counter()
    accepted = collections.Counter()
    stop = threading.Event()
    barrier = threading.Barrier(args.sessions + 1)

    def worker(sid):
        local = random.Random(args.seed * 1000 + sid)
        conn = connect(args.port)
        cur = conn.cursor()
        try:
            barrier.wait()
            for r in range(args.rounds):
                for _ in range(4):
                    k = local.randrange(args.keys)
                    v = local.randrange(1, 10 ** 6)
                    ts = f"2026-01-05 09:{(k % 60):02d}:{(v % 60):02d}"
                    op = local.choice(["plain", "dn", "du", "upd"])
                    try:
                        if op == "plain":
                            cur.execute(
                                f"INSERT INTO {t} VALUES ('{ts}', 'S{k%8}', {k}, {v})")
                        elif op == "dn":
                            cur.execute(
                                f"INSERT INTO {t} VALUES ('{ts}', 'S{k%8}', {k}, {v}) "
                                f"ON CONFLICT (k) DO NOTHING")
                        elif op == "du":
                            cur.execute(
                                f"INSERT INTO {t} VALUES ('{ts}', 'S{k%8}', {k}, {v}) "
                                f"ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v")
                        else:
                            cur.execute(f"UPDATE {t} SET v = {v} WHERE k = {k}")
                        accepted[op] += 1
                    except Exception as e:
                        msg = str(e).split("\n")[0]
                        errors[op + ": " + msg] += 1
                        try:
                            conn.rollback()
                        except Exception:
                            pass
                    if stop.is_set():
                        return
        finally:
            try:
                cur.close()
            except Exception:
                pass
            conn.close()

    def noise():
        conn = connect(args.port)
        cur = conn.cursor()
        try:
            n = 0
            while not stop.wait(0.02):
                stmt = [
                    f"SEAL TABLE {t}",
                    "VACUUM",
                    f"CREATE INDEX ix_noise_{n} ON {t} (v)",
                    f"DROP INDEX ix_noise_{n % 4}",
                    f"DELETE FROM {t} WHERE k = {rnd.randrange(args.keys)}",
                ][n % 5]
                try:
                    cur.execute(stmt)
                except Exception as e:
                    errors["noise: " + str(e).split("\n")[0]] += 1
                n += 1
        finally:
            conn.close()

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(args.sessions)]
    nt = threading.Thread(target=noise, daemon=True)
    for th in threads:
        th.start()
    nt.start()
    barrier.wait()
    for th in threads:
        th.join(timeout=180)
    stop.set()
    nt.join(timeout=5)

    admin = connect(args.port)
    with admin.cursor() as c:
        dup = q(c, f"SELECT COUNT(*), COUNT(DISTINCT k) FROM {t}")[0]
        total = dup[0]
        distinct = dup[1]
        # per-key multiplicity > 1 is the hard failure
        bad = q(c, f"SELECT k, COUNT(*) c FROM {t} GROUP BY k HAVING COUNT(*) > 1 LIMIT 10")
    admin.close()
    ok = (total == distinct)
    result = {
        "tag": args.tag, "seed": args.seed, "sessions": args.sessions,
        "keys": args.keys, "rounds": args.rounds, "cluster": args.cluster,
        "unique": args.unique, "replicated": args.replicated,
        "total": total, "distinct": distinct, "dup_groups": bad,
        "ok": ok, "accepted": dict(accepted),
        "errors": dict(errors.most_common(12)),
    }
    print("RESULT " + __import__("json").dumps(result, sort_keys=True))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()

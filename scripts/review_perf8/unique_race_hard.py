#!/usr/bin/env python3
"""Harder unique-key race: 200 concurrent clients across INSERT / COPY /
UPDATE-of-key / explicit tx, with optional leader kill -9 mid-flight.

Usage: ESUYO_BIN=<bin> PORT_BASE=<b> ROUNDS=<n> CLIENTS=<n> KEYS=<n> \
       KILL_LEADER=0|1 python3 -u unique_race_hard.py <workdir>

Reuses the review_perf7 cluster helpers. Checks every round:
  * all 3 nodes converge to byte-identical (a,v) dumps
  * no duplicate unique key `a` on any node
  * every acked INSERT/COPY/tx tag is present
  * counts E40001 / 23505 / 25006 by op type
"""
import io
import os
import signal
import sys
import threading
import time
import traceback
from collections import Counter

WORK = sys.argv[1]
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(HERE)), "src", "scripts", "review_perf7"))
# rp reads these at import time.
os.environ.setdefault("SCENARIO", "a")
os.environ.setdefault("ROUNDS", "1")
os.environ.setdefault("N", "100")
os.environ.setdefault("PORT_BASE", "20260")
import raft_race_probe as rp  # noqa: E402

PG = rp.PG
ROUNDS = int(os.environ.get("ROUNDS", "20"))
CLIENTS = int(os.environ.get("CLIENTS", "200"))
KEYS = int(os.environ.get("KEYS", "200"))
KILL_LEADER = os.environ.get("KILL_LEADER", "0") == "1"
FAILURES = []


def dump(node_port):
    c = rp.C(node_port)
    try:
        return c.q1("SELECT a, v FROM t ORDER BY a, v")
    finally:
        c.close()


def run_round(rnd, procs):
    leader = rp.find_leader()
    # Fixed table name so all workers share it; recreate fresh each round.
    lc = rp.C(PG[leader])
    lc.ex("DROP TABLE IF EXISTS t")
    lc.close()
    rp.setup_table(leader, "t", unique=True)

    barrier = threading.Barrier(CLIENTS)
    results = [None] * CLIENTS
    kinds = ["insert", "copy", "updkey", "tx"][:4]

    def worker(i):
        kind = kinds[i % 4]
        tag = 1_000_000 + i
        c = None
        try:
            for _attempt in range(20):
                try:
                    c = rp.C(PG[leader])
                    break
                except Exception:
                    time.sleep(0.1)
            barrier.wait(timeout=60)
            if KILL_LEADER and i == 0:
                # Another thread schedules the kill below.
                pass
            if kind == "insert":
                vals = ",".join(f"({k},{tag})" for k in range(KEYS))
                st = c.ex(f"INSERT INTO t VALUES {vals}")
                results[i] = ("insert", st[0], st[1] if len(st) > 1 else "", tag)
            elif kind == "copy":
                text = "".join(f"{k},{tag}\n" for k in range(KEYS))
                st = c.copy("t", text)
                results[i] = ("copy", st[0], st[1] if len(st) > 1 else "", tag)
            elif kind == "updkey":
                # Try to move several rows onto the same key range -> either
                # 23505 or a clean sequential result; never a duplicate.
                st = c.ex(f"UPDATE t SET a = a + 500000 WHERE a < {KEYS}")
                results[i] = ("updkey", st[0], st[1] if len(st) > 1 else "", tag)
            else:
                c.c.autocommit = False
                cur = c.c.cursor()
                cur.execute("BEGIN")
                vals = ",".join(f"({k + 1_000_000},{tag})" for k in range(KEYS))
                cur.execute(f"INSERT INTO t VALUES {vals}")
                try:
                    c.c.commit()
                    results[i] = ("tx", "ok", "", tag)
                except Exception as e:
                    results[i] = ("tx", "err", rp.sqlstate(e), tag)
        except Exception as e:
            results[i] = (kind, "exc", rp.sqlstate(e), tag, str(e)[:150])
        finally:
            if c is not None:
                c.close()

    killer = None
    if KILL_LEADER:
        def do_kill():
            time.sleep(0.05)
            rp.kill_node(leader, signal.SIGKILL)
            time.sleep(1.0)
            # pick a new leader among survivors
        killer = threading.Thread(target=do_kill, daemon=True)
        killer.start()

    ts = [threading.Thread(target=worker, args=(i,)) for i in range(CLIENTS)]
    for th in ts:
        th.start()
    for th in ts:
        th.join(timeout=90)
    if killer is not None:
        killer.join(timeout=10)

    if KILL_LEADER:
        # Rebring the killed node and wait for a leader again.
        rp.start_node(leader, extra=("--max-connections", "300"))
        for p in PG:
            rp.wait_tcp(p, timeout=60)
        rp.find_leader(timeout=90)

    # Convergence: poll all three nodes until identical.
    deadline = time.time() + 40
    dumps = None
    while time.time() < deadline:
        try:
            dumps = [dump(p) for p in PG]
        except Exception:
            dumps = None
        if dumps is not None and dumps[0] == dumps[1] == dumps[2]:
            break
        time.sleep(0.25)
    anomalies = []
    if dumps is None:
        anomalies.append("NO-DUMP (nodes never converged)")
    else:
        if not (dumps[0] == dumps[1] == dumps[2]):
            anomalies.append(f"DIVERGENCE counts={[len(d) for d in dumps]}")
        keys = [a for a, _ in dumps[0]]
        if len(keys) != len(set(keys)):
            dup = [k for k, n in Counter(keys).items() if n > 1]
            anomalies.append(f"DUPLICATE-KEYS {dup[:8]} count={len(dup)}")
    codes = Counter((r[0], r[1], r[2] if len(r) < 5 else f"{r[2]}:{r[4][:60]}")
                    for r in results if r is not None)
    n_e40001 = sum(v for (k, st, ss), v in codes.items() if ss and "40001" in ss)
    n_wedge = sum(v for r in results if r is None)
    if n_wedge:
        anomalies.append(f"WEDGE {n_wedge} workers never returned")
    if n_e40001:
        anomalies.append(f"E40001 {n_e40001}")
    # acked insert/copy/tx tags must be present
    acked = {r[3] for r in results if r is not None and r[1] == "ok" and r[0] != "updkey"}
    if dumps is not None:
        vals = {v for _, v in dumps[0]}
        missing = acked - vals
        if missing:
            anomalies.append(f"ACKED-MISSING {len(missing)} tags absent on all nodes")
    print(f"hard-r{rnd} kill={KILL_LEADER} rows={len(dumps[0]) if dumps else -1} "
          f"codes={dict(codes)} e40001={n_e40001} anomalies={anomalies[:5]}", flush=True)
    if anomalies:
        FAILURES.append(f"hard-r{rnd} " + " | ".join(anomalies)[:600])
    lc = rp.C(PG[rp.find_leader()])
    lc.ex("DROP TABLE IF EXISTS t")
    lc.close()


def main():
    procs = [rp.start_node(i, extra=("--max-connections", "300")) for i in (0, 1, 2)]
    try:
        for p in PG:
            rp.wait_tcp(p, timeout=90, proc=procs[rp.PG.index(p)])
        rp.find_leader()
        print(f"HARD clients={CLIENTS} keys={KEYS} rounds={ROUNDS} kill={KILL_LEADER} "
              f"base={rp.BASE}", flush=True)
        for rnd in range(ROUNDS):
            try:
                run_round(rnd, procs)
            except Exception:
                FAILURES.append("EXCEPTION r%d %s" % (rnd, traceback.format_exc()[-400:].replace("\n", " ")))
                print(traceback.format_exc(), flush=True)
    finally:
        rp.stop_all()
    print(f"SUMMARY hard fails={len(FAILURES)}", flush=True)
    for f in FAILURES:
        print(f"FAILURE {f}", flush=True)
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())

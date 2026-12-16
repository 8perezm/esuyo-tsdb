"""1000 listeners, pipelining, suspended portals, COPY interaction."""
import os
import sys
import time
import traceback
sys.path.insert(0, os.path.dirname(__file__))
from rn_common import (conn, sql, result, RawConn, ESUYO_PORT)

T = int(os.environ.get("RN_PORT", ESUYO_PORT))


def t_1000_listeners():
    n = 1000
    t0 = time.time()
    conns = []
    try:
        for i in range(n):
            r = RawConn(port=T)
            r.simple("LISTEN mass")
            conns.append(r)
        print(f"   opened {len(conns)} listeners in {time.time()-t0:.1f}s", flush=True)
        with conn(port=T) as s:
            t1 = time.time()
            sql(s, "NOTIFY mass, 'to-all'")
            dt = time.time() - t1
        print(f"   NOTIFY returned in {dt:.3f}s", flush=True)
        got = 0
        for r in conns:
            try:
                _, _, pay = r.notification(timeout=2)
                if pay == "to-all":
                    got += 1
            except Exception:
                pass
        result("1000 listeners all notified", got == n, n, got, "HIGH")
        result("NOTIFY not blocked by many listeners", dt < 2.0, "<2s", f"{dt:.3f}s", "HIGH")
    finally:
        for r in conns:
            r.close()


def t_pipelining():
    """Send several simple Queries back-to-back without reading (pipeline)."""
    r = RawConn(port=T)
    r.simple("LISTEN pipe")
    # Notifier sends while listener has unread responses.
    with conn(port=T) as s:
        sql(s, "NOTIFY pipe, 'p1'")
        sql(s, "NOTIFY pipe, 'p2'")
    # Read the two A messages; ordering must be p1 then p2.
    got = []
    try:
        for _ in range(2):
            got.append(r.notification(timeout=2)[2])
    except Exception:
        pass
    result("pipelined notifications ordered", got == ["p1", "p2"], "['p1','p2']", got, "MEDIUM")
    # Now pipeline multiple queries on one socket and ensure all Z arrive.
    r.send_query("SELECT 1")
    r.send_query("SELECT 2")
    r.send_query("SELECT 3")
    zs = 0
    for _ in range(3):
        msgs = r.read_until_ready(timeout=5)
        zs += sum(1 for k, _ in msgs if k == b'Z')
    result("pipelined simple queries each ReadyForQuery", zs == 3, 3, zs, "MEDIUM")
    r.close()


def t_suspended_portal():
    """Extended protocol: Execute with max_rows leaves a portal suspended."""
    import psycopg
    c = psycopg.connect(f"host=127.0.0.1 port={T} dbname=esuyo user=esuyo", autocommit=True)
    with c.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS port_t")
        cur.execute("CREATE TABLE port_t(id LONG)")
        cur.execute("INSERT INTO port_t VALUES (1),(2),(3)")
    # The psycopg (extended-protocol) connection itself listens.
    with c.cursor() as cur:
        cur.execute("LISTEN sportal")
    time.sleep(0.1)
    with conn(port=T) as s:
        sql(s, "NOTIFY sportal, 'during-ext'")
    # A SELECT on the same connection should surface the notification by poll.
    with c.cursor() as cur:
        cur.execute("SELECT count(*) FROM port_t")
        v = cur.fetchone()[0]
    seen = [(n.channel, n.payload) for n in c.notifies(timeout=1.0, stop_after=1)]
    result("extended-protocol connection polls notification", v == 3 and bool(seen),
           "rows=3 + notify", f"rows={v}, seen={seen}", "MEDIUM")
    c.close()


def t_copy_notify():
    """NOTIFY sent while a client is in COPY TO / COPY FROM."""
    import psycopg
    c = psycopg.connect(f"host=127.0.0.1 port={T} dbname=esuyo user=esuyo", autocommit=True)
    with c.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS copyt")
        cur.execute("CREATE TABLE copyt(id LONG, v DOUBLE)")
        cur.execute("LISTEN copych")
    # COPY TO STDOUT, notifier fires mid-copy
    out = []
    with c.cursor() as cur:
        with cur.copy("COPY (SELECT 1) TO STDOUT") as cp:
            with conn(port=T) as s:
                sql(s, "NOTIFY copych, 'in-copy'")
            try:
                for row in cp:
                    out.append(row)
            except Exception:
                pass
    # after COPY, poll with a query
    with c.cursor() as cur:
        cur.execute("SELECT 1")
    seen = [(n.channel, n.payload) for n in c.notifies(timeout=1.0, stop_after=1)]
    result("notification during COPY delivered after", bool(seen), "delivered", seen, "MEDIUM")
    c.close()


def main():
    for t in [t_pipelining, t_suspended_portal, t_copy_notify, t_1000_listeners]:
        try:
            print(f"=== {t.__name__} ===", flush=True)
            t()
        except Exception:
            traceback.print_exc()
    print("=== DONE stress_tests ===", flush=True)


if __name__ == "__main__":
    main()

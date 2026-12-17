"""COPY ... WITH (SUBSCRIBE) after REVOKE: does an established feed keep
delivering rows once SELECT has been revoked?

A background thread starts a live subscription as `sub_r` (granted SELECT),
reads rows into a queue; the main thread REVOKEs SELECT as superuser, then
INSERTs a fresh row and checks whether the revoked subscriber receives it.

Run on the server:
  PYTHONPATH=$HOME/bench/pyclient timeout 90 python3 subscribe_revoke.py
"""
from __future__ import annotations
import json
import queue
import sys
import threading
import time
import psycopg
from util import Result, outcome

ES = dict(host="127.0.0.1", port=19910, dbname="esuyo", connect_timeout=5)


def conn(user, pw):
    return psycopg.connect(user=user, password=pw, autocommit=True, **ES)


def subscriber(q, errbox):
    """Thread body: start the live subscription and forward rows."""
    try:
        with conn("sub_r", "subpw") as c:
            with c.cursor() as cur:
                with cur.copy("COPY sub_t TO STDOUT WITH (FORMAT binary, SUBSCRIBE)") as cp:
                    for row in cp:
                        q.put(("row", tuple(row)))
    except Exception as e:
        errbox.append(type(e).__name__ + ": " + str(e)[:200])
        q.put(("err", None))


def main():
    res = Result()
    admin = conn("esuyo", "bootpw")
    try:
        admin.execute("DROP TABLE IF EXISTS sub_t")
        admin.execute("CREATE TABLE sub_t (a LONG)")
        admin.execute("INSERT INTO sub_t VALUES (1)")
        for r in ("sub_r",):
            try:
                admin.execute("DROP ROLE IF EXISTS " + r)
            except Exception:
                pass
        admin.execute("CREATE ROLE sub_r LOGIN PASSWORD 'subpw'")
        admin.execute("GRANT SELECT ON sub_t TO sub_r")

        # Baseline: a role with no grant cannot start a subscription.
        try:
            admin.execute("DROP ROLE IF EXISTS nosel_r")
            admin.execute("CREATE ROLE nosel_r LOGIN PASSWORD 'noselpw'")
        except Exception:
            pass
        no_select = outcome(lambda: conn("nosel_r", "noselpw"))
        if no_select[0] == "ok":
            def try_copy():
                with conn("nosel_r", "noselpw") as c:
                    with c.cursor() as cur:
                        with cur.copy("COPY sub_t TO STDOUT WITH (FORMAT binary, SUBSCRIBE)") as cp:
                            return "started"
            no_select = outcome(try_copy)

        # Start the live subscriber.
        q = queue.Queue()
        errbox = []
        t = threading.Thread(target=subscriber, args=(q, errbox), daemon=True)
        t.start()
        # Control: insert a row BEFORE any revoke and confirm the live feed
        # delivers it (validates that the harness actually reads the stream).
        time.sleep(1.0)
        admin.execute("INSERT INTO sub_t VALUES (42)")
        control = []
        deadline = time.time() + 6
        while time.time() < deadline:
            try:
                item = q.get(timeout=0.4)
            except queue.Empty:
                continue
            if item[0] == "row":
                control.append(item[1])
                if any(r and "42" in str(r) for r in control):
                    break
            else:
                break
        baseline = control

        # Revoke SELECT, confirm plain SELECT is now denied, then insert a new row.
        admin.execute("REVOKE SELECT ON sub_t FROM sub_r")
        direct = outcome(lambda: conn("sub_r", "subpw").execute("SELECT a FROM sub_t").fetchall())
        admin.execute("INSERT INTO sub_t VALUES (777777)")

        # See if the revoked subscriber still receives the new row.
        got = []
        deadline = time.time() + 8
        while time.time() < deadline:
            try:
                item = q.get(timeout=0.5)
            except queue.Empty:
                continue
            if item[0] == "row":
                got.append(item[1])
                if any(r and str(777777) in str(r) for r in got):
                    break
            else:
                break

        def has_long(row, val):
            try:
                bs = bytes(row)
                return val.to_bytes(8, "big") in bs
            except Exception:
                return str(val) in str(row)

        leaked = any(has_long(r, 777777) for r in got)
        control_ok = any(has_long(r, 42) for r in control)
        res.add("subscribe", "no-SELECT role cannot start SUBSCRIBE",
                ("ok", "started-denied-by-PG-unavailable"), no_select,
                note="PG has no COPY SUBSCRIBE; esuyo should refuse without SELECT")
        res.info("subscribe", "control row 42 delivered pre-revoke", "YES" if control_ok else "NO")
        res.info("subscribe", "control rows (pre-revoke)", str(baseline))
        res.info("subscribe", "direct SELECT after REVOKE (sub_r)", str(direct))
        res.info("subscribe", "rows received after REVOKE+INSERT", str(got))
        res.info("subscribe", "worker errors", str(errbox))
        res.info("subscribe", "REVOKED SUBSCRIBER STILL GOT ROW 777777", "YES" if leaked else "NO")

        # Print a clean verdict independent of the PG-vs-ES classifier.
        print("VERDICT no-select-start:", no_select)
        print("VERDICT direct-select-after-revoke:", direct)
        print("VERDICT leaked-after-revoke:", leaked, "rows=", got)
    finally:
        try:
            admin.close()
        except Exception:
            pass

    res.save("subscribe_revoke.json")
    print(json.dumps(res.summary(), indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())

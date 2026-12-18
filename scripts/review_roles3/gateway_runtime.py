"""Gateway runtime: identity forwarding, pooled-backend state leakage,
and privilege escalation via SET ROLE / SET SESSION AUTHORIZATION /
RESET ROLE / DISCARD ALL.

Gateway on 127.0.0.1:19930 (cleartext client auth), single esuyo leader
backend on 19920. Catalog roles: reader/writer/plain.

Run: PYTHONPATH=$HOME/bench/pyclient timeout 90 python3 gateway_runtime.py
"""
from __future__ import annotations
import json
import sys
import psycopg
from util import Result, outcome

GW = dict(host="127.0.0.1", port=19930, dbname="esuyo", connect_timeout=5)


def conn(user, pw):
    return psycopg.connect(user=user, password=pw, autocommit=True, **GW)


def main():
    res = Result()
    try:
        # --- baseline enforcement through the gateway ---
        r = conn("reader", "readerpw")
        res.add("gw", "reader SELECT gw_t", ("ok", ""), outcome(lambda: r.execute("SELECT a FROM gw_t").fetchall()))
        res.add("gw", "reader INSERT gw_t (must be denied)", ("err", "42501", ""),
                outcome(lambda: r.execute("INSERT INTO gw_t VALUES (11)")))
        res.add("gw", "reader SELECT secret_t (no grant, denied)", ("err", "42501", ""),
                outcome(lambda: r.execute("SELECT a FROM secret_t").fetchall()))

        p = conn("plain", "plainpw")
        res.add("gw", "plain SELECT gw_t (no grant, denied)", ("err", "42501", ""),
                outcome(lambda: p.execute("SELECT a FROM gw_t").fetchall()))

        w = conn("writer", "writerpw")
        res.add("gw", "writer INSERT gw_t", ("ok", ""), outcome(lambda: w.execute("INSERT INTO gw_t VALUES (12)")))
        w.close()

        # --- identity-change attempts as a low-privilege role ---
        def identity_attempt(sql):
            return outcome(lambda: r.execute(sql))

        for label, sql in (
            ("reader SET SESSION AUTHORIZATION esuyo", "SET SESSION AUTHORIZATION esuyo"),
            ("reader SET ROLE esuyo", "SET ROLE esuyo"),
            ("reader SET ROLE writer", "SET ROLE writer"),
        ):
            o = outcome(lambda: r.execute(sql))
            res.info("identity", label, str(o))
            # after any attempt, re-check the protected table
            after = outcome(lambda: r.execute("SELECT a FROM secret_t").fetchall())
            res.info("identity", "  secret_t readable after " + label,
                     "LEAK" if after[0] == "ok" else "denied " + str(after[1]))

        # DISCARD ALL / RESET ROLE must not elevate to the superuser backend identity.
        for sql in ("DISCARD ALL", "RESET ROLE", "RESET ALL", "SET ROLE NONE"):
            o = outcome(lambda: r.execute(sql))
            after = outcome(lambda: r.execute("SELECT a FROM secret_t").fetchall())
            after2 = outcome(lambda: r.execute("INSERT INTO secret_t VALUES (500)"))
            res.info("identity", "after %s: secret_t SELECT=%s INSERT=%s" % (sql, after, after2), str(o))

        r.close()

        # --- cross-user state leakage on reused pooled backends ---
        # User A sets session params + prepares a statement, then disconnects.
        a = conn("writer", "writerpw")
        a.execute("SET DateStyle TO 'German, DMY'")
        # Cache a prepared statement through the extended protocol (Parse/Bind).
        a.execute("SELECT a FROM gw_t", prepare=True)
        a_state = outcome(lambda: a.execute("SHOW DateStyle").fetchone())
        a.close()

        # User B connects afresh; must not inherit A's SET or prepared statement.
        b = conn("reader", "readerpw")
        b_show = outcome(lambda: b.execute("SHOW DateStyle").fetchone())
        b_exec = outcome(lambda: b.execute("EXECUTE gw_ps").fetchall())
        b_select = outcome(lambda: b.execute("SELECT a FROM gw_t").fetchall())
        b_secret = outcome(lambda: b.execute("SELECT a FROM secret_t").fetchall())
        res.info("pool", "A SHOW DateStyle", str(a_state))
        res.info("pool", "B SHOW DateStyle after A disconnect", str(b_show))
        res.info("pool", "B EXECUTE A's prepared statement", str(b_exec))
        res.info("pool", "B normal SELECT gw_t", str(b_select))
        res.info("pool", "B SELECT secret_t (must be denied)", str(b_secret))
        b.close()

        # --- same-connection disconnect/reconnect as different users, repeated ---
        for i in range(4):
            who = "reader" if i % 2 == 0 else "plain"
            c = conn(who, who + "pw")
            o = outcome(lambda: c.execute("SELECT a FROM gw_t").fetchall())
            res.info("pool", "reconnect#%d as %s SELECT gw_t" % (i, who), str(o))
            c.close()

    except Exception as e:
        res.info("harness", "exception", type(e).__name__ + ": " + str(e)[:200])
    res.save("gateway_runtime.json")
    print(json.dumps(res.summary(), indent=1))
    for r in res.rows:
        print("[%-8s] %s :: %s" % (r["severity"], r["label"], r["note"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""asyncpg prepared-statement characterisation (round 4)."""
import asyncio, json, sys
sys.path.insert(0, ".")
import asyncpg
from prepared_gap import raw_simple, TESTS

HOST, PORT = "127.0.0.1", 19911

async def one(sql):
    c = await asyncpg.connect(host=HOST, port=PORT, user="esuyo", database="esuyo", timeout=5)
    try:
        st = await c.prepare(sql)
        r = await st.fetch()
        return ("ok", "rows=%d" % len(r))
    except Exception as e:
        return ("err", getattr(e, "sqlstate", None) or "XXXX", str(e).splitlines()[0][:180])
    finally:
        await c.close()

async def main():
    out = []
    for name, sql, prep in TESTS:
        def reset():
            for p in prep:
                raw_simple(p)
        reset()
        r = await one(sql)
        reset()
        out.append(dict(name=name, sql=sql, asyncpg_prepare=list(r)))
        print(f"{name:22} asyncpg.prepare={r[0]}:{r[1]}")
    json.dump(out, open("asyncpg_prep.json", "w"), indent=1)

asyncio.run(main())

"""Minimal, verifiable repro: COPY (SELECT ...) TO leaks table data."""
import util

util.fresh_world_pg(); util.fresh_world_es()

def do(side):
    if side == "PG":
        c = util.pgconn("plain_r")
        sel = lambda: util.pgconn("plain_r").execute("SELECT a FROM t")
    else:
        c = util.esconn("plain_r", "pw")
        sel = lambda: util.esconn("plain_r", "pw").execute("SELECT a FROM t")
    try:
        with c.cursor() as cur:
            with cur.copy("COPY (SELECT a, b, c FROM t) TO STDOUT") as cp:
                data = bytes(cp.read())
        print(f"{side} COPY(query): {len(data)} bytes -> {data!r}")
    except Exception as e:
        print(f"{side} COPY(query) DENIED: {getattr(e,'sqlstate',None)} {str(e).split(chr(10))[0]}")
    try:
        rows = sel().fetchall()
        print(f"{side} plain SELECT: ALLOWED {rows} (UNEXPECTED)")
    except Exception as e:
        print(f"{side} plain SELECT: {getattr(e,'sqlstate',None)} {str(e).split(chr(10))[0]}")

do("PG")
do("ES")

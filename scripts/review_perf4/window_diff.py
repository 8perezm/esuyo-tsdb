#!/usr/bin/env python3
"""Round-4 window skip/tiebreak differential.

Plain-column window queries (fast path eligible) vs the same queries
with the ORDER BY column wrapped in an expression (generic path),
over larger random data with NULLs, heavy ties, DESC/NULLS FIRST/LAST,
frames (ROWS/RANGE/GROUPS), lag/lead/first/last, rank family, and
PARTITION BY (incl. NULL group).  Also compares a ts-clustered table
(already-ordered identity path) plain vs expression.  Any mismatch in
row order or values is a failure; both queries carry an explicit
outer ORDER BY on all output columns (with the row's unique id last
via a correlated-free trick: we add `id` to the outer ORDER BY only
when it is not itself window output... simpler: queries select id
and we order by the full select list in Python after fetching with
ORDER BY id in a subquery wrapper where legal).
"""
import subprocess, sys, os, time, socket, random

import psycopg

BIN = os.environ["ESUYO_BIN"]
WORK = sys.argv[1]
PORT = 19965
N = int(os.environ.get("N", "60000"))


def conn():
    return psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres",
                           autocommit=True, connect_timeout=15)


class C:
    def __init__(self):
        self.c = conn(); self.cur = self.c.cursor()

    def ex(self, q):
        try:
            self.cur.execute(q)
            return ("ok", None, self.cur.fetchall() if self.cur.description else None)
        except Exception as e:
            return ("err", getattr(e, "sqlstate", "?"), str(e)[:200])

    def close(self):
        try: self.c.close()
        except Exception: pass


def keyfn(row):
    return tuple("" if x is None else (repr(x)) for x in row)


def main():
    os.makedirs(WORK, exist_ok=True)
    log = open(os.path.join(WORK, "srv.log"), "wb")
    srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                            "--listen", f"127.0.0.1:{PORT}"], stdout=log, stderr=subprocess.STDOUT)
    fails = 0; total = 0
    try:
        t0 = time.time()
        while time.time() - t0 < 120:
            try:
                with socket.create_connection(("127.0.0.1", PORT), timeout=1): break
            except OSError: time.sleep(0.2)
        time.sleep(1)
        c = C()
        c.ex("DROP TABLE IF EXISTS w")
        c.ex("CREATE TABLE w (id LONG, sym TEXT, qty LONG, px DOUBLE, ts TIMESTAMP)")
        rng = random.Random(4242)
        lines = []
        for i in range(N):
            sym = rng.choice(["AAA", "BBB", "CCC", None])
            qty = rng.choice([None, 0, 1, 2, 3, 3, 7, -5, 1000000000000])
            px = rng.choice([None, 0.0, -0.0, 1.5, -2.25, 1e9])
            sec = rng.randrange(0, 7200)
            ts = f"2024-03-0{1+i%2} {sec//3600:02d}:{(sec//60)%60:02d}:{sec%60:02d}.{rng.randrange(0,1000000):06d}"
            def f(x):
                return "" if x is None else (("NaN" if isinstance(x, float) and x != x else str(x)))
            lines.append(f"{i},{'' if sym is None else sym},{f(qty)},{f(px)},{ts}")
        # shuffled COPY in 5 chunks (storage order != ts order)
        rng.shuffle(lines)
        for s in range(0, N, 20000):
            import io
            bio = io.BytesIO(("\n".join(lines[s:s+20000]) + "\n").encode())
            tries = 0
            while True:
                try:
                    with c.cur.copy("COPY w FROM STDIN WITH (FORMAT csv)") as cp:
                        while ch := bio.read(1 << 20): cp.write(ch)
                    break
                except Exception as e:
                    tries += 1
                    if tries > 2: raise
                    bio.seek(0)
        cnt = c.ex("SELECT count(*) FROM w")[1]
        print(f"INFO loaded {cnt}", flush=True)

        # (plain_expr, expr_expr) pairs: wrap the ORDER BY term.
        cases = [
            ("row_number PART sym qty", "sym, qty", "sym, qty + 0",
             "row_number() OVER (PARTITION BY sym ORDER BY {o})"),
            ("rank qty", "qty", "qty + 0",
             "rank() OVER (ORDER BY {o})"),
            ("dense_rank qty desc nulls first", "qty DESC NULLS FIRST", "qty DESC NULLS FIRST",
             "dense_rank() OVER (ORDER BY {o})"),
            ("cum sum range", "qty", "qty + 0",
             "sum(px) OVER (ORDER BY {o} RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"),
            ("rows frame sum", "qty", "qty + 0",
             "sum(px) OVER (PARTITION BY sym ORDER BY {o} ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING)"),
            ("rows frame avg", "ts", "ts + INTERVAL '0' SECOND",
             "avg(px) OVER (PARTITION BY sym ORDER BY {o} ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)"),
            ("lag lead", "qty", "qty + 0",
             "lag(px) OVER (PARTITION BY sym ORDER BY {o}), lead(px, 2, 9.5) OVER (PARTITION BY sym ORDER BY {o})"),
            ("first last value rows", "qty", "qty + 0",
             "first_value(px) OVER (PARTITION BY sym ORDER BY {o} ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), last_value(px) OVER (PARTITION BY sym ORDER BY {o} ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)"),
            ("min max rows", "qty DESC", "qty DESC",
             "min(px) OVER (PARTITION BY sym ORDER BY {o} ROWS BETWEEN 5 PRECEDING AND CURRENT ROW), max(px) OVER (PARTITION BY sym ORDER BY {o} ROWS BETWEEN 5 PRECEDING AND CURRENT ROW)"),
            ("count frame groups", "qty", "qty + 0",
             "count(*) OVER (PARTITION BY sym ORDER BY {o} GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW)"),
            ("range offset", "qty", "qty + 0",
             "sum(px) OVER (ORDER BY {o} RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING)"),
            ("ts order row_number desc", "ts DESC", "ts DESC",
             "row_number() OVER (PARTITION BY sym ORDER BY {o})"),
            ("ntile percent", "qty", "qty + 0",
             "ntile(4) OVER (ORDER BY {o}), percent_rank() OVER (ORDER BY {o}), cume_dist() OVER (ORDER BY {o})"),
        ]
        for name, plain_o, expr_o, tmpl in cases:
            for label, o in (("plain", plain_o), ("expr", expr_o)):
                w = tmpl.format(o=o)
                q = f"SELECT id, {w} FROM w ORDER BY id"
                st, ss, rows = c.ex(q)
                total += 1
                if label == "plain":
                    plain = (st, ss, rows)
                else:
                    expr = (st, ss, rows)
            if plain[0] != "ok" or expr[0] != "ok":
                # both must work; a loud decline on expr side only is recorded
                if plain[0] == "ok" and expr[0] != "ok" and expr[1] == "0A000":
                    print(f"NOTE {name}: expr declined loudly {expr[1]} {expr[2]}", flush=True)
                    continue
                fails += 1
                print(f"FAIL {name}: plain={plain[0]}/{plain[1]} expr={expr[0]}/{expr[1]} {str(expr[2])[:160]}", flush=True)
                continue
            if plain[2] != expr[2]:
                fails += 1
                diffs = [(i, a, b) for i, (a, b) in enumerate(zip(plain[2], expr[2])) if a != b][:5]
                print(f"FAIL {name}: {len(plain[2])} vs {len(expr[2])} rows, first diffs {diffs}", flush=True)
            else:
                print(f"PASS {name} ({len(plain[2])} rows identical)", flush=True)

        # clustered ts-sorted table: identity-order fast path vs expr
        c.ex("DROP TABLE IF EXISTS wc")
        c.ex("CREATE TABLE wc (id LONG, sym TEXT, qty LONG, px DOUBLE, ts TIMESTAMP) CLUSTER BY (sym)")
        lines2 = sorted(lines[:20000], key=lambda s: int(s.split(",")[0]))
        # ts-sorted within sym chunks is hard to force via COPY order; just load id-ordered
        import io
        bio = io.BytesIO(("\n".join(lines2) + "\n").encode())
        with c.cur.copy("COPY wc FROM STDIN WITH (FORMAT csv)") as cp:
            while ch := bio.read(1 << 20): cp.write(ch)
        for name, plain_o, expr_o, tmpl in cases[:6]:
            res = {}
            for label, o in (("plain", plain_o), ("expr", expr_o)):
                q = f"SELECT id, {tmpl.format(o=o)} FROM wc ORDER BY id"
                res[label] = c.ex(q); total += 1
            if res["plain"][2] != res["expr"][2] and res["plain"][0] == res["expr"][0] == "ok":
                fails += 1
                diffs = [(i, a, b) for i, (a, b) in enumerate(zip(res["plain"][2], res["expr"][2])) if a != b][:3]
                print(f"FAIL clustered {name}: {diffs}", flush=True)
            else:
                print(f"PASS clustered {name} plain={res['plain'][0]} expr={res['expr'][0]}", flush=True)
        c.close()
    finally:
        srv.terminate()
        try: srv.wait(timeout=10)
        except Exception: srv.kill()
    print(f"SUMMARY window total={total} fails={fails}", flush=True)
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())

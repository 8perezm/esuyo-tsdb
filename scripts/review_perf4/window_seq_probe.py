#!/usr/bin/env python3
"""Sequential (<8192 rows) window skip tiebreak probe (perf3 LOW-3):
clustered table, heavy ties, row_number/lag plain vs expr-forced."""
import subprocess, sys, os, time, socket, random, io
import psycopg
BIN = os.environ["ESUYO_BIN"]; WORK = sys.argv[1]; PORT = 19967
os.makedirs(WORK, exist_ok=True)
log = open(os.path.join(WORK, "srv.log"), "wb")
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}"], stdout=log, stderr=subprocess.STDOUT)
try:
    for _ in range(300):
        try:
            with socket.create_connection(("127.0.0.1", PORT), timeout=1): break
        except OSError: time.sleep(0.1)
    time.sleep(0.5)
    c = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres", autocommit=True, connect_timeout=10)
    cur = c.cursor()
    def ex(q):
        cur.execute(q); return cur.fetchall() if cur.description else None
    def load(table, clustered, n, seed):
        ex(f"DROP TABLE IF EXISTS {table}")
        ex(f"CREATE TABLE {table} (id LONG, sym TEXT, qty LONG, px DOUBLE)" + (" CLUSTER BY (sym)" if clustered else ""))
        rng = random.Random(seed); lines = []
        for i in range(n):
            sym = rng.choice(["AAA", "BBB", None])
            qty = rng.choice([None, 0, 1, 1, 2, 3])
            lines.append(f"{i},{'' if sym is None else sym},{'' if qty is None else qty},{i%7}.5")
        if not clustered:
            rng.shuffle(lines)
        bio = io.BytesIO(("\n".join(lines) + "\n").encode())
        with cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
            while ch := bio.read(1 << 20): cp.write(ch)
    for clustered in (True, False):
        for n in (4000, 20000):
            t = f"w{'c' if clustered else 'p'}{n}"
            load(t, clustered, n, 99)
            for label, tmpl in [
                ("row_number", "row_number() OVER (PARTITION BY sym ORDER BY {o})"),
                ("lag", "lag(px) OVER (PARTITION BY sym ORDER BY {o})"),
                ("first_value", "first_value(px) OVER (PARTITION BY sym ORDER BY {o} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"),
            ]:
                plain = ex(f"SELECT id, {tmpl.format(o='qty')} FROM {t} ORDER BY id")
                expr = ex(f"SELECT id, {tmpl.format(o='qty + 0')} FROM {t} ORDER BY id")
                again = ex(f"SELECT id, {tmpl.format(o='qty')} FROM {t} ORDER BY id")
                same_pe = plain == expr; same_det = plain == again
                nd = sum(1 for a, b in zip(plain, expr) if a != b)
                print(f"{'PASS' if same_pe and same_det else 'DIFF'} {t} {label}: plain==expr={same_pe} diffrows={nd} deterministic={same_det}", flush=True)
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()
print("done", flush=True)

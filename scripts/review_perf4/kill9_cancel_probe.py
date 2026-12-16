#!/usr/bin/env python3
"""Kill -9 mid-COPY (UNIQUE) atomicity + pg_cancel_backend mid-COPY/CREATE INDEX."""
import subprocess, sys, os, time, signal, threading, socket, io
import psycopg
BIN = os.environ["ESUYO_BIN"]; WORK = sys.argv[1]; PORT = 19968
N = 3_000_000


def conn():
    return psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres", autocommit=True, connect_timeout=10)


def ss(e):
    return getattr(e, "sqlstate", None) or "?????"


class C:
    def __init__(self):
        self.c = conn(); self.cur = self.c.cursor()

    def ex(self, q):
        try:
            self.cur.execute(q)
            return ("ok", None, self.cur.fetchall() if self.cur.description else None)
        except Exception as e:
            return ("err", ss(e), str(e)[:180])

    def q1(self, q):
        self.cur.execute(q); return self.cur.fetchall()

    def copy(self, table, data):
        try:
            bio = io.BytesIO(data if isinstance(data, bytes) else data.encode())
            with self.cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
                while ch := bio.read(1 << 20): cp.write(ch)
            return ("ok", None, None)
        except Exception as e:
            return ("err", ss(e), str(e)[:180])

    def close(self):
        try: self.c.close()
        except Exception: pass


def start(data):
    log = open(os.path.join(WORK, "srv.log"), "ab")
    p = subprocess.Popen([BIN, "--data-dir", data, "--auth", "trust", "--listen", f"127.0.0.1:{PORT}"],
                         stdout=log, stderr=log)
    t0 = time.time()
    while time.time() - t0 < 90:
        if p.poll() is not None: raise RuntimeError("server exited")
        try:
            with socket.create_connection(("127.0.0.1", PORT), timeout=1): break
        except OSError: time.sleep(0.1)
    time.sleep(0.4)
    return p


def main():
    os.makedirs(WORK, exist_ok=True)
    data = os.path.join(WORK, "data")
    txt = "".join(f"{i},{i}\n" for i in range(N)).encode()
    fails = []
    for rnd, delay in enumerate((0.15, 0.6, 1.1)):
        srv = start(data)
        c = C(); c.ex("DROP TABLE IF EXISTS k9"); c.ex("CREATE TABLE k9 (a LONG, v LONG)")
        c.ex("CREATE UNIQUE INDEX uq_k9 ON k9 (a)"); c.close()
        res = {}
        def do_copy():
            cc = C(); res["st"] = cc.copy("k9", txt); cc.close()
        th = threading.Thread(target=do_copy, daemon=True); th.start()
        time.sleep(delay); srv.send_signal(signal.SIGKILL); srv.wait(timeout=30); th.join(timeout=30)
        srv = start(data)
        c = C(); cnt = c.q1("SELECT count(*) FROM k9")[0][0]
        dups = c.q1("SELECT count(*) FROM (SELECT a, count(*) c2 FROM k9 GROUP BY a HAVING c2>1) s")[0][0]
        print(f"K9 round{rnd} delay={delay} count={cnt} dups={dups} client={res.get('st')}", flush=True)
        if cnt not in (0, N) or dups != 0:
            fails.append(f"k9-r{rnd}"); print("FAIL K9 non-atomic/dup", flush=True)
        if cnt == N:
            st = c.ex("INSERT INTO k9 VALUES (12345,1)"); st2 = c.ex("INSERT INTO k9 VALUES (99999999,1)")
            print(f"  landed: dup-probe={st[1]} fresh={st2[0]}", flush=True)
            if st[0] != "err" or st2[0] != "ok": fails.append(f"k9-r{rnd}-probe")
        else:
            st = c.ex("INSERT INTO k9 VALUES (12345,1)")
            print(f"  empty: key-reuse={st[0]}", flush=True)
            if st[0] != "ok": fails.append(f"k9-r{rnd}-reuse")
        c.close(); srv.terminate()
        try: srv.wait(timeout=10)
        except Exception: srv.kill()
        import shutil; shutil.rmtree(data, ignore_errors=True)
    # pg_cancel_backend mid-COPY with raised limit (so 53200 cannot mask the cancel)
    srv = start(data)
    c = C(); c.ex("CREATE TABLE cx (a LONG, v LONG)"); c.ex("CREATE UNIQUE INDEX uq_cx ON cx (a)")
    victim = {}
    def vcopy():
        vc = C(); vc.ex("SET esuyo_query_memory_limit = '536870912'")
        victim["pid"] = vc.q1("SELECT pg_backend_pid()")[0][0]
        victim["st"] = vc.copy("cx", txt); vc.close()
    th = threading.Thread(target=vcopy, daemon=True); th.start(); time.sleep(0.35)
    canc = C(); cr = canc.ex(f"SELECT pg_cancel_backend({victim.get('pid')})"); canc.close()
    th.join(timeout=60)
    cnt = c.q1("SELECT count(*) FROM cx")[0][0]
    print(f"CANCEL victim={victim.get('st')} cancelres={cr} count={cnt} alive={th.is_alive()}", flush=True)
    if cnt not in (0, N):
        fails.append("cancel-partial"); print("FAIL cancel partial", flush=True)
    if victim.get("st", (None,))[0] == "ok" and cnt == 0:
        fails.append("cancel-lost"); print("FAIL cancel reported ok but count 0", flush=True)
    c.close(); srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()
    print(f"SUMMARY kill9/cancel fails={fails}", flush=True)
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())

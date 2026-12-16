#!/usr/bin/env python3
"""Round-4 MED-1 end-to-end memory-limit + cancel probes over pgwire.

Server is started by this script with --query-memory-limit-bytes 32MB.
Cases: COPY of a big unique key set, CREATE UNIQUE INDEX build,
dense SAMPLE BY; each must fail 53200 cleanly under the limit and
succeed after raising it (SET esuyo_query_memory_limit='0'), with no
partial state.  Cancels (statement_timeout and pg_cancel_backend
where supported) mid-COPY / mid-index-build must leave no partial
state and the server alive.
"""
import subprocess, sys, os, time, threading, socket, io

import psycopg

BIN = os.environ["ESUYO_BIN"]
WORK = sys.argv[1]
PORT = int(os.environ.get("PORT", "19962"))


def conn():
    return psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=postgres",
                           autocommit=True, connect_timeout=10)


def ss(e):
    return getattr(e, "sqlstate", None) or getattr(getattr(e, "diag", None), "sqlstate", None) or "?????"


class C:
    def __init__(self):
        self.c = conn(); self.cur = self.c.cursor()

    def ex(self, q):
        try:
            self.cur.execute(q)
            if self.cur.description:
                return ("ok", None, self.cur.fetchall())
            return ("ok", None, self.cur.rowcount)
        except Exception as e:
            return ("err", ss(e), str(e)[:220])

    def q1(self, q):
        self.cur.execute(q); return self.cur.fetchall()

    def copy(self, table, text):
        try:
            bio = io.BytesIO(text.encode() if isinstance(text, str) else text)
            with self.cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
                while ch := bio.read(1 << 20):
                    cp.write(ch)
            return ("ok", None, None)
        except Exception as e:
            return ("err", ss(e), str(e)[:220])

    def close(self):
        try: self.c.close()
        except Exception: pass


def report(name, got, want):
    flag = "PASS" if got == want else "FAIL"
    print(f"{flag} {name}: got={got} want={want}", flush=True)
    return got == want


def main():
    os.makedirs(WORK, exist_ok=True)
    log = open(os.path.join(WORK, "srv.log"), "wb")
    srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                            "--listen", f"127.0.0.1:{PORT}",
                            "--query-memory-limit-bytes", "33554432"],
                           stdout=log, stderr=subprocess.STDOUT)
    fails = []
    try:
        t0 = time.time()
        while time.time() - t0 < 60:
            if srv.poll() is not None:
                raise RuntimeError("server exited")
            try:
                with socket.create_connection(("127.0.0.1", PORT), timeout=1):
                    break
            except OSError:
                time.sleep(0.1)

        def rss():
            try:
                for line in open(f"/proc/{srv.pid}/status"):
                    if line.startswith("VmRSS"):
                        return line.strip()
            except Exception as e:
                return f"rss-unavail {e}"
            return "?"

        # ---- A: COPY 2M unique keys under 32MB -------------------------
        m = C()
        m.ex("DROP TABLE IF EXISTS mu"); m.ex("CREATE TABLE mu (a LONG, v LONG)")
        m.ex("CREATE UNIQUE INDEX uq_mu ON mu (a)")
        txt2m = "".join(f"{i},{i}\n" for i in range(2_000_000))
        t = time.time(); st = m.copy("mu", txt2m); wall = time.time() - t
        cnt = m.q1("SELECT count(*) FROM mu")[0][0]
        print(f"INFO A copy-2M@32MB st={st} wall={wall:.1f}s count={cnt} {rss()}", flush=True)
        if not report("A1 copy-2M fails 53200", st[1], "53200"): fails.append("A1")
        if not report("A2 count==0 after 53200", cnt, 0): fails.append("A2")
        # raise the limit on the same session, then retry on a fresh one too
        print("INFO A set-limit:", m.ex("SET esuyo_query_memory_limit = '0'"), flush=True)
        t = time.time(); st = m.copy("mu", txt2m); wall = time.time() - t
        cnt = m.q1("SELECT count(*) FROM mu")[0][0]
        print(f"INFO A copy-2M@raised st={st} wall={wall:.1f}s count={cnt}", flush=True)
        if not report("A3 copy succeeds after raise", st[0], "ok"): fails.append("A3")
        if not report("A4 count==2000000", cnt, 2000000): fails.append("A4")
        m.close()

        # ---- B: CREATE UNIQUE INDEX over 2M rows under 32MB ------------
        f = C()
        f.ex("SET esuyo_query_memory_limit = '0'")
        f.ex("DROP TABLE IF EXISTS bx"); f.ex("CREATE TABLE bx (a LONG, v LONG)")
        st = f.copy("bx", txt2m)
        print(f"INFO B load st={st}", flush=True)
        f.close()
        b = C()  # default (CLI) 32MB limit
        t = time.time(); st = b.ex("CREATE UNIQUE INDEX uq_bx ON bx (a)"); wall = time.time() - t
        print(f"INFO B create-unique@32MB st={st} wall={wall:.1f}s {rss()}", flush=True)
        # index exists? duplicate insert must fail 23505 if it does
        dup = b.ex("INSERT INTO bx VALUES (5,999)")
        print(f"INFO B dup-probe after attempt: {dup}", flush=True)
        if dup[0] == "ok":
            b.ex("DELETE FROM bx WHERE a=5 AND v=999")
            idx_got = "absent"
        else:
            idx_got = f"present({dup[1]})"
        if not report("B1 index build fails 53200 @32MB", st[1], "53200"): fails.append("B1")
        if not report("B2 index absent after 53200", idx_got, "absent"): fails.append("B2")
        b.ex("SET esuyo_query_memory_limit = '0'")
        st = b.ex("CREATE UNIQUE INDEX uq_bx ON bx (a)")
        dup = C(); dupst = dup.ex("INSERT INTO bx VALUES (5,999)"); dup.close()
        print(f"INFO B create@raised={st} dup-probe={dupst}", flush=True)
        if not report("B3 index build succeeds after raise", st[0], "ok"): fails.append("B3")
        if not report("B4 dup rejected 23505", dupst[1], "23505"): fails.append("B4")
        b.close()

        # ---- C: dense SAMPLE BY under 32MB -----------------------------
        s = C(); s.ex("SET esuyo_query_memory_limit = '0'")
        s.ex("DROP TABLE IF EXISTS ms")
        s.ex("CREATE TABLE ms (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        lines = "".join(f"2024-03-0{1+i%2} {(i//3600)%24:02d}:{(i//60)%60:02d}:{i%60:02d}.{i%1000:03d},S{i%10},{i%89}.5\n"
                        for i in range(400_000))
        st = s.copy("ms", lines); print(f"INFO C load st={st}", flush=True)
        s.close()
        d = C()  # 32MB
        st = d.ex("SELECT ts, count(*), first(px), last(px), min(px), max(px) FROM ms SAMPLE BY 25ms")
        n25 = len(st[2]) if st[0] == "ok" and st[2] else 0
        print(f"INFO C sample25ms@32MB st={st[0]}/{st[1]} msg={str(st[2])[:140]} rows={n25}", flush=True)
        if not report("C1 dense SAMPLE BY fails 53200 @32MB", st[1], "53200"): fails.append("C1")
        st1 = d.ex("SELECT ts, count(*) FROM ms SAMPLE BY 1s")
        print(f"INFO C sample1s@32MB st={st1[0]}/{st1[1]} rows={len(st1[2]) if st1[2] else 0}", flush=True)
        if not report("C2 coarse SAMPLE BY fits @32MB", st1[0], "ok"): fails.append("C2")
        d.ex("SET esuyo_query_memory_limit = '0'")
        st = d.ex("SELECT ts, count(*), first(px), last(px), min(px), max(px) FROM ms SAMPLE BY 25ms")
        print(f"INFO C sample25ms@raised st={st[0]}/{st[1]} rows={len(st[2]) if st[2] else 0}", flush=True)
        if not report("C3 dense SAMPLE BY succeeds after raise", st[0], "ok"): fails.append("C3")
        d.close()

        # ---- D: cancels leave no partial state -------------------------
        x = C(); x.ex("SET esuyo_query_memory_limit = '0'")
        x.ex("DROP TABLE IF EXISTS cx"); x.ex("CREATE TABLE cx (a LONG, v LONG)")
        x.ex("CREATE UNIQUE INDEX uq_cx ON cx (a)")
        txt3m = "".join(f"{i},{i}\n" for i in range(3_000_000))
        x.ex("SET statement_timeout = '100ms'")
        t = time.time(); st = x.copy("cx", txt3m); wall = time.time() - t
        x.ex("SET statement_timeout = '0'")
        cnt = x.q1("SELECT count(*) FROM cx")[0][0]
        print(f"INFO D1 copy-timeout st={st} wall={wall:.2f}s count={cnt}", flush=True)
        if not report("D1a count==0 after timeout-copy", cnt, 0): fails.append("D1a")
        st2 = x.ex("INSERT INTO cx VALUES (42,42)")
        print(f"INFO D1 key-reuse after cancel: {st2}", flush=True)
        if not report("D1b key reusable after cancel", st2[0], "ok"): fails.append("D1b")
        x.ex("DELETE FROM cx WHERE a=42")

        # pg_cancel_backend mid-COPY (author claims plumbing; test it)
        canceller = C()
        pid_r = None
        try:
            pid_r = x.q1("SELECT pg_backend_pid()")  # x is idle now; use a dedicated conn below
        except Exception as e:
            print(f"INFO D2 pg_backend_pid unsupported: {e}", flush=True)
        victim_holder = {}

        def victim():
            vc = C(); victim_holder["c"] = vc
            try:
                victim_holder["pid"] = vc.q1("SELECT pg_backend_pid()")[0][0]
            except Exception as e:
                victim_holder["pid_err"] = str(e)[:160]
            victim_holder["res"] = vc.copy("cx", txt3m)
            victim_holder["vc"] = vc

        th = threading.Thread(target=victim, daemon=True); th.start()
        time.sleep(0.4)
        vp = victim_holder.get("pid")
        print(f"INFO D2 victim pid={vp} pid_err={victim_holder.get('pid_err')}", flush=True)
        cancel_res = None
        if vp:
            cancel_res = canceller.ex(f"SELECT pg_cancel_backend({vp})")
            print(f"INFO D2 pg_cancel_backend -> {cancel_res}", flush=True)
        th.join(timeout=120)
        vres = victim_holder.get("res")
        cnt = x.q1("SELECT count(*) FROM cx")[0][0]
        print(f"INFO D2 victim-copy res={vres} alive={th.is_alive()} count={cnt}", flush=True)
        if cnt not in (0, 3_000_000):
            fails.append("D2-partial")
            print(f"FAIL D2 partial count={cnt}", flush=True)
        else:
            print(f"PASS D2 atomic (count={cnt})", flush=True)
        if "vc" in victim_holder: victim_holder["vc"].close()
        canceller.close()

        # statement_timeout during CREATE UNIQUE INDEX over bx-sized data
        x.ex("DROP TABLE IF EXISTS cy"); x.ex("CREATE TABLE cy (a LONG, v LONG)")
        x.copy("cy", txt2m)
        x.ex("DROP INDEX IF EXISTS uq_cy")
        x.ex("SET statement_timeout = '50ms'")
        t = time.time(); st = x.ex("CREATE UNIQUE INDEX uq_cy ON cy (a)"); wall = time.time() - t
        x.ex("SET statement_timeout = '0'")
        dup = x.ex("INSERT INTO cy VALUES (5,999)")
        print(f"INFO D3 create-index-timeout st={st} wall={wall:.2f}s dup-probe={dup}", flush=True)
        cleanup = x.ex("DELETE FROM cy WHERE a=5 AND v=999") if dup[0] == "ok" else None
        idx_present = dup[0] != "ok"
        # either aborted (index absent, dup inserts) or completed before
        # the deadline was observed (index present, dup rejected): both
        # are atomic outcomes; anything else (53200 etc.) is recorded.
        if idx_present and st[0] == "err" and st[1] not in ("57014",):
            print(f"NOTE D3 index present but stmt reported {st} (outcome-unknown shape)", flush=True)
        cnt = x.q1("SELECT count(*) FROM cy")[0][0]
        print(f"INFO D3 cy count={cnt} cleanup={cleanup} rss={rss()}", flush=True)
        if cnt not in (2_000_000,):
            fails.append("D3-count")
        x.close()

        alive = C(); st = alive.ex("SELECT 1"); alive.close()
        print(f"INFO server-alive probe: {st} {rss()}", flush=True)
        if st[0] != "ok":
            fails.append("ALIVE")
    finally:
        srv.terminate()
        try: srv.wait(timeout=10)
        except Exception: srv.kill()
    print(f"SUMMARY mem fails={fails}", flush=True)
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Shared helpers for review-tz5 differential probes (esuyo vs PG18)."""
import os, sys, subprocess, time, shutil, atexit, re
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

BASE = os.path.expanduser(os.environ.get("ES_BASE", "~/bench/wt-review-tz5-srv"))
BIN = os.environ.get("ESUYO_BIN", os.path.join(BASE, "esuyo-server"))
PG_DSN = os.environ.get("PG_DSN", "host=127.0.0.1 port=19750 dbname=postgres user=agent")
PWD = "change-me"

class Server:
    def __init__(self, port, name, extra=None):
        self.port = port
        self.data = os.path.join(BASE, "data-" + name)
        self.copy_dir = os.path.join(BASE, "copyfiles")
        self.p = None
        self.conn = None
        self.extra = extra or []
    def start(self):
        if os.path.exists(self.data):
            shutil.rmtree(self.data)
        os.makedirs(self.copy_dir, exist_ok=True)
        env = dict(os.environ); env["ESUYO_PASSWORD"] = PWD
        args = [BIN, "--data-dir", self.data, "--listen",
                "127.0.0.1:%d" % self.port, "--copy-dir", self.copy_dir] + self.extra
        self.p = subprocess.Popen(args, env=env, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, text=True)
        atexit.register(self.stop)
        for _ in range(200):
            time.sleep(0.15)
            if self.p.poll() is not None:
                print(self.p.stdout.read()); raise RuntimeError("server died")
            try:
                self.conn = psycopg.connect(host="127.0.0.1", port=self.port,
                        user="esuyo", password=PWD, dbname="esuyo",
                        autocommit=True, connect_timeout=2)
                break
            except Exception:
                continue
        if not self.conn: raise RuntimeError("no connect")
        self.cur = self.conn.cursor()
        return self
    def connect(self, **kw):
        return psycopg.connect(host="127.0.0.1", port=self.port, user="esuyo",
                               password=PWD, dbname="esuyo", autocommit=True, **kw)
    def stop(self):
        try:
            if self.conn: self.conn.close()
        except Exception: pass
        if self.p:
            self.p.terminate()
            try: self.p.wait(timeout=5)
            except Exception: self.p.kill()
    def q(self, sql, params=None):
        try:
            self.cur.execute(sql, params)
            try: rows = self.cur.fetchall()
            except Exception: rows = None
            return rows, None, self.cur.description
        except Exception as e:
            return None, "%s %s" % (getattr(e, "sqlstate", None), str(e).splitlines()[0]), None

def pgconn():
    return psycopg.connect(PG_DSN, autocommit=True)

def norm(v):
    v = str(v)
    # PG omits an all-zero fractional part; esuyo prints .000000
    v = re.sub(r"\.0{1,6}(?=$|[+-])", "", v)
    return v

def run(cur, sql, params=None):
    try:
        if params is not None: cur.execute(sql, params)
        else: cur.execute(sql)
        try: rows = [tuple(norm(x) for x in r) for r in cur.fetchall()]
        except Exception: rows = []
        return rows, None
    except Exception as e:
        return None, "%s %s" % (getattr(e, "sqlstate", None), str(e).splitlines()[0][:200])

class Compare:
    def __init__(self, ec, pc):
        self.ec, self.pc = ec, pc
        self.total = 0
        self.mis = []
    def cmp(self, cat, label, sql, note=""):
        self.total += 1
        er, ee = run(self.ec, sql)
        pr, pe = run(self.pc, sql)
        if ee and pe:
            # Both error: compare SQLSTATE class only if both have one.
            es = (ee.split() or [""])[0]; ps = (pe.split() or [""])[0]
            if es.split("-")[0] != ps.split("-")[0]:
                self.mis.append((cat, label, "ERR " + ee, "ERR " + pe, note))
                return False
            return True
        if ee or pe:
            self.mis.append((cat, label, "ERR " + str(ee or er), "ERR " + str(pe or pr), note))
            return False
        if er != pr:
            self.mis.append((cat, label, er, pr, note))
            return False
        return True
    def report(self, path=None, limit=200):
        from collections import Counter
        lines = ["TOTAL=%d MISMATCHES=%d" % (self.total, len(self.mis)),
                 "BY_CATEGORY=" + repr(Counter(x[0] for x in self.mis).most_common())]
        seen = Counter()
        for m in self.mis:
            key = (m[0], str(m[1])[:40])
            if seen[key] >= 4: continue
            seen[key] += 1
            lines.append("MIS %s | %s | ES=%s | PG=%s | %s" % m)
        text = "\n".join(lines) + "\n"
        print(text)
        if path:
            with open(path, "w") as f: f.write(text)
        return len(self.mis)

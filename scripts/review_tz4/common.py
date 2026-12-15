#!/usr/bin/env python3
import os, sys, subprocess, time, shutil, atexit
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

BASE = os.path.expanduser("~/bench/wt-review-tz4")
BIN = os.environ.get("ESUYO_BIN", os.path.join(BASE, "esuyo-server"))
PWD = "change-me"

class Server:
    def __init__(self, port, name, extra=None):
        self.port = port
        self.data = os.path.join(BASE, f"data-{name}")
        self.copy_dir = os.path.join(BASE, "copyfiles")
        self.p = None
        self.conn = None
    def start(self, extra=None):
        if os.path.exists(self.data):
            shutil.rmtree(self.data)
        os.makedirs(self.copy_dir, exist_ok=True)
        env = dict(os.environ); env["ESUYO_PASSWORD"] = PWD
        args = [BIN, "--data-dir", self.data, "--listen", f"127.0.0.1:{self.port}", "--copy-dir", self.copy_dir]
        if extra: args += extra
        self.p = subprocess.Popen(args, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        atexit.register(self.stop)
        for _ in range(150):
            time.sleep(0.2)
            if self.p.poll() is not None:
                print(self.p.stdout.read()); raise RuntimeError("server died")
            try:
                self.conn = psycopg.connect(host="127.0.0.1", port=self.port, user="esuyo", password=PWD, dbname="esuyo", autocommit=True, connect_timeout=2)
                break
            except Exception:
                continue
        if not self.conn: raise RuntimeError("no connect")
        self.cur = self.conn.cursor()
        return self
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
            if params is not None:
                self.cur.execute(sql, params)
            else:
                self.cur.execute(sql)
            try: r = self.cur.fetchall()
            except Exception: r = str(self.cur.pgresult.command_status if self.cur.pgresult else "")
            return r, None, self.cur.description
        except Exception as e:
            return None, f"{getattr(e,'sqlstate',None)} {e}", None
    def show(self, sql, params=None):
        r, err, desc = self.q(sql, params)
        print(f"{sql!r} params={params!r} => rows={r} err={err} desc={[(d.name,d.type_code) for d in desc] if desc else None}", flush=True)
        return r, err, desc

PASS=0; FAIL=0; FAILS=[]
def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS+=1; print(f"PASS {name} {detail}", flush=True)
    else:
        FAIL+=1; FAILS.append((name,detail)); print(f"FAIL {name} :: {detail}", flush=True)
def summary(label):
    print(f"=== SUMMARY {label} PASS={PASS} FAIL={FAIL} ===", flush=True)
    for n,d in FAILS: print(f"  FAIL {n}: {d}", flush=True)

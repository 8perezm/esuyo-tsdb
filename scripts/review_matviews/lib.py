#!/usr/bin/env python3
"""Shared helpers for the matviews adversarial review harness."""
import os, pathlib, shutil, signal, subprocess, sys, time
import psycopg

HERE = pathlib.Path(__file__).resolve().parent
ROOT = pathlib.Path(os.environ.get("MV_ROOT", pathlib.Path.home() / "bench" / "wt-review-matviews-srv"))
BIN = pathlib.Path(os.environ.get("ESUYO_BIN", ROOT / "target" / "debug" / "esuyo-server"))
WORK = pathlib.Path(os.environ.get("ESUYO_WORK", ROOT / "work"))

def free_port():
    import socket
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

class Server:
    def __init__(self, name, extra_args=(), port=None, data_dir=None, env=None, fresh=True, bin=None, wait=True):
        WORK.mkdir(parents=True, exist_ok=True)
        self.dir = pathlib.Path(data_dir) if data_dir else WORK / name
        if fresh and self.dir.exists():
            shutil.rmtree(self.dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.port = port or free_port()
        self.log = WORK / (name + ".log")
        self.env = dict(os.environ); self.env["CARGO_PROFILE_DEV_DEBUG"]="0"
        if env: self.env.update(env)
        self.args = [str(bin or BIN), "--data-dir", str(self.dir), "--listen", f"127.0.0.1:{self.port}",
                     "--auth", "trust", "--max-connections", "80"] + [str(a) for a in extra_args]
        self._logf = None
        self.proc = None
        self.start(wait=wait)

    def start(self, wait=True):
        self._logf = open(self.log, "ab")
        self.proc = subprocess.Popen(self.args, stdout=self._logf, stderr=subprocess.STDOUT,
                                     stdin=subprocess.DEVNULL, env=self.env,
                                     start_new_session=True)
        if wait: self.wait_ready()

    def alive(self): return self.proc is not None and self.proc.poll() is None

    def wait_ready(self, timeout=30):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            if not self.alive():
                tail = ""
                try: tail = self.log.read_text(errors="replace")[-3000:]
                except Exception: pass
                raise RuntimeError(f"{self.name} died at startup\n{tail}")
            try:
                c = psycopg.connect(self.dsn(), connect_timeout=2); c.close(); return self
            except Exception as e:
                last = e; time.sleep(0.1)
        raise RuntimeError(f"{self.name} not ready: {last}")

    def dsn(self): return f"host=127.0.0.1 port={self.port} dbname=esuyo user=esuyo"

    def conn(self, autocommit=True):
        c = psycopg.connect(self.dsn(), autocommit=autocommit, connect_timeout=5)
        return c

    def kill9(self):
        if self.proc and self.proc.poll() is None:
            try: os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
            except Exception:
                try: self.proc.kill()
                except Exception: pass
            try: self.proc.wait(timeout=5)
            except Exception: pass
        self.proc = None
        try:
            if self._logf: self._logf.close()
        except Exception: pass

    def stop(self):
        if self.proc and self.proc.poll() is None:
            try: os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
            except Exception:
                try: self.proc.terminate()
                except Exception: pass
            try: self.proc.wait(timeout=8)
            except Exception: self.kill9()
        self.proc = None
        try:
            if self._logf: self._logf.close()
        except Exception: pass

    def restart(self):
        self.kill9(); self.start(); return self.conn()

    def tail_log(self, n=30):
        try: return "\n".join(self.log.read_text(errors="replace").splitlines()[-n:])
        except Exception: return ""

def try_sql(c, sql, params=None):
    try:
        cur = c.cursor(); cur.execute(sql, params)
        rows = cur.fetchall() if cur.description else None
        return True, rows
    except Exception as e:
        try: c.rollback()
        except Exception: pass
        return False, e

def q(c, sql, params=None):
    ok, r = try_sql(c, sql, params)
    if not ok: raise r
    return r

def rows_sorted(c, sql):
    rows = q(c, sql) or []
    return sorted(rows, key=lambda r: tuple((x is not None, str(x)) for x in r))

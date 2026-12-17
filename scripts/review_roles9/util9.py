"""Round-9 independent review helpers (Hy4). Own ports 22100-22149.

Server-side helper: imports psycopg from $HOME/bench/pyclient.
"""
import json, os, time, subprocess, socket
from collections import Counter
import psycopg

ROOT = os.path.expanduser("~/bench/wt-review-roles8-srv")
BIN = ROOT + "/target/release/esuyo-server"
GW = ROOT + "/target/release/esuyo-gateway"
RUN = ROOT + "/run9"
PW = "Role9!Passw0rd1"


def dsn(port, user, pw=None, db="esuyo", **kw):
    s = "host=127.0.0.1 port=%d user=%s dbname=%s connect_timeout=5" % (port, user, db)
    if pw is not None:
        s += " password=" + pw
    for k, v in kw.items():
        s += " %s=%s" % (k, v)
    return s


def conn(port, user="esuyo", pw="bootpw", **kw):
    return psycopg.connect(dsn(port, user, pw, **kw), autocommit=True)


def run(c, sql, params=None):
    try:
        cur = c.cursor()
        cur.execute(sql, params)
        if cur.description:
            rows = cur.fetchall()
            return ("ok", [tuple(str(x) for x in r) for r in rows[:40]])
        return ("ok", cur.statusmessage or "")
    except psycopg.Error as e:
        return ("err", e.sqlstate or "?????", str(e).split("\n")[0][:180])
    except Exception as e:
        return ("err", "XXXX", type(e).__name__ + ": " + str(e)[:160])


def wait_port(port, proc=None, seconds=20):
    end = time.time() + seconds
    while time.time() < end:
        try:
            s = socket.create_connection(("127.0.0.1", port), 0.4)
            s.close()
            return True
        except OSError:
            if proc is not None and proc.poll() is not None:
                return False
            time.sleep(0.1)
    return False


def start_es(name, port, extra=None):
    os.makedirs(RUN, exist_ok=True)
    pwfile = RUN + "/es_pw"
    if not os.path.exists(pwfile):
        with open(pwfile, "w") as f:
            f.write("bootpw\n")
    dd = RUN + "/" + name
    args = [BIN, "--data-dir", dd, "--listen", "127.0.0.1:%d" % port,
            "--auth", "scram", "--user", "esuyo", "--password-file", pwfile,
            "--repl-listen", "off"]
    if extra:
        args += extra
    log = open(dd + ".log", "w")
    p = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT,
                         stdin=subprocess.DEVNULL)
    if not wait_port(port, p):
        p.terminate()
        try:
            p.wait(timeout=5)
        except Exception:
            p.kill()
        raise RuntimeError("server %s port %d did not start; log=%s" % (name, port, dd + ".log"))
    return p, log


def stop(p, log=None):
    if p is None:
        return
    p.terminate()
    try:
        p.wait(timeout=8)
    except Exception:
        p.kill()
        try:
            p.wait(timeout=5)
        except Exception:
            pass
    if log is not None:
        log.close()


class Res:
    def __init__(self):
        self.rows = []

    def add(self, group, label, pg, es, note="", expect=None):
        pa, ea = pg[0] == "ok", es[0] == "ok"
        if expect is None:
            sev = "OK" if pa == ea else ("SECURITY" if ea else "AVAIL")
        else:
            sev = "OK" if es[0] == expect else "FAIL"
        self.rows.append(dict(group=group, label=label, pg=pg, es=es,
                              severity=sev, note=str(note)[:400]))
        if sev != "OK":
            print("%-8s %s/%s PG=%s ES=%s :: %s" % (sev, group, label, pg[0], es[0], str(note)[:120]), flush=True)
        return sev

    def fact(self, group, label, es, expect, note=""):
        sev = "OK" if es[0] == expect else "FAIL"
        self.rows.append(dict(group=group, label=label, pg=[], es=es,
                              severity=sev, note=str(note)[:400]))
        if sev != "OK":
            print("%-8s(fact) %s/%s ES=%s exp=%s :: %s" % (sev, group, label, es, expect, str(note)[:120]), flush=True)
        return sev

    def info(self, group, label, detail):
        self.rows.append(dict(group=group, label=label, pg=[], es=[],
                              severity="INFO", note=str(detail)[:500]))
        print("INFO     %s/%s :: %s" % (group, label, str(detail)[:160]), flush=True)

    def save(self, path):
        with open(path, "w") as f:
            json.dump(self.rows, f, indent=1, default=str)
        print("summary", dict(Counter(r["severity"] for r in self.rows)),
              "total", len(self.rows), flush=True)

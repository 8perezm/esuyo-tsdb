#!/usr/bin/env python3
"""Old/new binary compatibility, run on the server (miguel@192.168.5.40).
NEW = this branch's esuyo-server, OLD = ~/bench/review-int14/esuyo-server.
"""
import os, pathlib, shutil, signal, subprocess, sys, time
import psycopg

B = pathlib.Path.home() / "bench/wt-review-matviews2/compat"
B.mkdir(parents=True, exist_ok=True)
NEW = str(B.parent / "new-esuyo-server")
OLD = str(pathlib.Path.home() / "bench/review-int14/esuyo-server")
ENV = dict(os.environ)
ENV["PYTHONPATH"] = str(pathlib.Path.home() / "bench/pyclient")


def start(bin, data, port, logname):
    log = open(B / logname, "ab")
    p = subprocess.Popen([bin, "--data-dir", str(data), "--listen", "127.0.0.1:%d" % port,
                          "--auth", "trust", "--max-connections", "20"],
                         stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                         start_new_session=True, env=ENV)
    for _ in range(60):
        try:
            c = psycopg.connect("host=127.0.0.1 port=%d dbname=esuyo user=esuyo" % port,
                                connect_timeout=2, autocommit=True)
            c.close()
            return p
        except Exception:
            if p.poll() is not None:
                return p
            time.sleep(0.1)
    return p


def stop(p):
    if p and p.poll() is None:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        except Exception:
            p.terminate()
        try:
            p.wait(timeout=8)
        except Exception:
            os.killpg(os.getpgid(p.pid), signal.SIGKILL)


def q(port, sql):
    try:
        c = psycopg.connect("host=127.0.0.1 port=%d dbname=esuyo user=esuyo" % port,
                            connect_timeout=3, autocommit=True)
        try:
            cur = c.execute(sql)
            r = cur.fetchall() if cur.description else None
            return "OK", r
        except Exception as e:
            return "ERR", str(e)[:180]
        finally:
            c.close()
    except Exception as e:
        return "CONNERR", str(e)[:180]


def main():
    d1 = B / "newdata"
    shutil.rmtree(d1, ignore_errors=True)
    p = start(NEW, d1, 19570, "new_on_new.log")
    print("new create:", q(19570, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)"))
    print("new insert:", q(19570, "INSERT INTO t VALUES ('2026-12-11 10:00:00','AAA',5)"))
    print("new mv:", q(19570, "CREATE MATERIALIZED VIEW mv AS SELECT sym, SUM(qty) AS s FROM t GROUP BY sym"))
    stop(p)

    # Old binary opening a new data dir with a matview.
    p = start(OLD, d1, 19571, "old_on_new.log")
    print("OLD-ON-NEW select mv:", q(19571, "SELECT * FROM mv"))
    stop(p)
    log = (B / "old_on_new.log").read_text(errors="replace")
    for kw in ["CorruptLog", "incompatible", "unknown record", "fence"]:
        print("OLD-ON-NEW log has %r:" % kw, kw.lower() in log.lower())

    # New binary opening an old data dir.
    d2 = B / "olddata"
    shutil.rmtree(d2, ignore_errors=True)
    p = start(OLD, d2, 19572, "old_on_old.log")
    print("old create:", q(19572, "CREATE TABLE ot (ts TIMESTAMP, v LONG)"))
    print("old insert:", q(19572, "INSERT INTO ot VALUES ('2026-12-11 10:00:00',7)"))
    stop(p)
    p = start(NEW, d2, 19573, "new_on_old.log")
    print("NEW-ON-OLD select ot:", q(19573, "SELECT * FROM ot"))
    print("NEW-ON-OLD create mv:", q(19573, "CREATE MATERIALIZED VIEW omv AS SELECT SUM(v) AS s FROM ot"))
    stop(p)
    log = (B / "new_on_old.log").read_text(errors="replace")
    for kw in ["CorruptLog", "incompatible"]:
        print("NEW-ON-OLD log has %r:" % kw, kw.lower() in log.lower())


if __name__ == "__main__":
    main()

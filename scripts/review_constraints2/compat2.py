"""Recovery / compatibility probes:

A. data dir produced by the OLD binary opened by this build (and vice versa);
B. new AlterOp tags 9 (AddColumnExprDefault) / 10 (AddColumnGenerated) in WAL:
   an OLD follower receiving them must refuse cleanly, not corrupt;
C. DDL journal frames (AlterTable / RenameTable / SetTableConstraints): clean
   reopen replays them and leaves enforcement intact.

OLD = ~/bench/review-int14/esuyo-server (pre-fix, Dec 15).
NEW = the build under review.
"""
import json
import os
import signal
import subprocess
import sys
import time
import uuid

OLD_BIN = os.environ.get("RC2_OLD_BIN", os.path.expanduser("~/bench/review-int14/esuyo-server"))
NEW_BIN = os.environ.get(
    "RC2_NEW_BIN",
    os.path.expanduser("~/bench/wt-review-constraints2-srv/target/debug/esuyo-server"))
WORK = os.environ.get("RC2_WORK", os.path.expanduser("~/bench/wt-review-constraints2-srv/compatwork"))


def conn(port, timeout=10):
    import psycopg
    return psycopg.connect(host="127.0.0.1", port=port, user="esuyo", dbname="esuyo",
                           autocommit=True, connect_timeout=timeout)


def ex(c, sql):
    try:
        with c.cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchall() if cur.description else []
            return {"ok": True, "rows": [[str(x) for x in r] for r in rows]}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "sqlstate": getattr(e, "sqlstate", None),
                "message": str(e).splitlines()[0][:140] if str(e) else repr(e)}


def start(binary, port, data, extra=None, repl=None, follow=None, secret=None):
    os.makedirs(data, exist_ok=True)
    log = os.path.join(data, "server.log")
    a = [binary, "--data-dir", data, "--listen", "127.0.0.1:%d" % port,
         "--auth", "trust", "--user", "esuyo", "--max-connections", "100"]
    if secret:
        a += ["--cluster-secret-file", secret]
    if repl is not None:
        a += ["--role", "leader" if follow is None else "replica",
              "--repl-listen", "127.0.0.1:%d" % repl]
    if follow is not None:
        a += ["--follow", "127.0.0.1:%d" % follow]
    if extra:
        a += extra
    lf = open(log, "a")
    p = subprocess.Popen(a, stdout=lf, stderr=subprocess.STDOUT, start_new_session=True)
    deadline = time.time() + 40
    while time.time() < deadline:
        if p.poll() is not None:
            return p, {"error": "exited rc=%s" % p.returncode, "log": log}
        try:
            c = conn(port, timeout=2)
            c.execute("select 1")
            c.close()
            return p, {"ok": True, "log": log}
        except Exception:
            time.sleep(0.2)
    return p, {"error": "not ready", "log": log}


def stop(p):
    if p and p.poll() is None:
        p.terminate()
        try:
            p.wait(timeout=20)
        except Exception:
            os.killpg(os.getpgid(p.pid), signal.SIGKILL)
            p.wait(timeout=10)


def kill9(p):
    if p and p.poll() is None:
        os.killpg(os.getpgid(p.pid), signal.SIGKILL)
        p.wait(timeout=10)


def logtail(data, n=30):
    p = os.path.join(data, "server.log")
    try:
        return open(p).read().splitlines()[-n:]
    except Exception:
        return []


def test_old_to_new(work):
    tag = uuid.uuid4().hex[:6]
    d = os.path.join(work, "old2new-" + tag)
    port = 19681
    out = {"case": "old_data_opened_by_new"}
    p, s = start(OLD_BIN, port, d)
    out["old_start"] = s
    try:
        c = conn(port)
        t = "ot_%s" % tag
        out["create"] = ex(c, "CREATE TABLE %s (ts TIMESTAMP, id LONG, v LONG)" % t)
        out["setnn"] = ex(c, "ALTER TABLE %s ALTER COLUMN id SET NOT NULL" % t)
        out["addck"] = ex(c, "ALTER TABLE %s ADD CONSTRAINT ck CHECK (v>0)" % t)
        out["ins_ok"] = ex(c, "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',1,3)" % t)
        out["ins_bad"] = ex(c, "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',2,-1)" % t)
        out["ins_null"] = ex(c, "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',NULL,2)" % t)
        out["sel"] = ex(c, "SELECT id,v FROM %s" % t)
        c.close()
    finally:
        stop(p)
    p2, s2 = start(NEW_BIN, port, d)
    out["new_start"] = s2
    try:
        c = conn(port)
        t = "ot_%s" % tag
        out["new_sel"] = ex(c, "SELECT id,v FROM %s" % t)
        out["new_ins_bad"] = ex(c, "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',3,-1)" % t)
        out["new_ins_null"] = ex(c, "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',NULL,2)" % t)
        out["new_ins_ok"] = ex(c, "INSERT INTO %s (ts,id,v) VALUES ('2020-01-01 00:00:00',4,5)" % t)
        out["new_sel2"] = ex(c, "SELECT id,v FROM %s ORDER BY id" % t)
        c.close()
    finally:
        stop(p2)
    out["log"] = logtail(d)
    return out


def test_new_to_old(work):
    tag = uuid.uuid4().hex[:6]
    d = os.path.join(work, "new2old-" + tag)
    port = 19682
    out = {"case": "new_data_opened_by_old"}
    p, s = start(NEW_BIN, port, d)
    out["new_start"] = s
    try:
        c = conn(port)
        t = "nt_%s" % tag
        out["create"] = ex(c, "CREATE TABLE %s (ts TIMESTAMP, id LONG)" % t)
        out["ins"] = ex(c, "INSERT INTO %s VALUES ('2020-01-01 00:00:00',1),('2020-01-02 00:00:00',2)" % t)
        # tag 9 and tag 10 enter WAL/standalone journal here
        out["add_expr"] = ex(c, "ALTER TABLE %s ADD COLUMN d TIMESTAMP DEFAULT now()" % t)
        out["add_gen"] = ex(c, "ALTER TABLE %s ADD COLUMN g LONG GENERATED ALWAYS AS (id * 2) STORED" % t)
        out["new_sel"] = ex(c, "SELECT id,g FROM %s ORDER BY id" % t)
        c.close()
    finally:
        stop(p)
    p2, s2 = start(OLD_BIN, port, d)
    out["old_start"] = s2
    try:
        c = conn(port, timeout=5)
        t = "nt_%s" % tag
        out["old_sel"] = ex(c, "SELECT id,g FROM %s ORDER BY id" % t)
        out["old_ins"] = ex(c, "INSERT INTO %s (ts,id) VALUES ('2020-01-03 00:00:00',3)" % t)
        out["old_sel2"] = ex(c, "SELECT id,g FROM %s ORDER BY id" % t)
        c.close()
    except Exception as e:  # noqa: BLE001
        out["old_conn_error"] = repr(e)
    finally:
        stop(p2)
    out["log"] = logtail(d)
    return out


def test_old_follower_tags(work):
    tag = uuid.uuid4().hex[:6]
    d = os.path.join(work, "oldfollow-" + tag)
    secret = os.path.join(d, "secret")
    os.makedirs(d, exist_ok=True)
    with open(secret, "w") as f:
        f.write("review-constraints2-secret\n")
    lp, rp = 19683, 19684
    fp, frp = 19685, 19686
    out = {"case": "old_follower_receives_tags_9_10"}
    pl, sl = start(NEW_BIN, lp, os.path.join(d, "leader"), extra=["--wal-sync", "batch"],
                   repl=rp, secret=secret)
    out["leader_start"] = sl
    if not sl.get("ok"):
        stop(pl)
        return out
    pf, sf = start(OLD_BIN, fp, os.path.join(d, "follower"), repl=frp, follow=rp, secret=secret)
    out["follower_start"] = sf
    try:
        c = conn(lp)
        t = "of_%s" % tag
        out["create"] = ex(c, "CREATE TABLE %s (ts TIMESTAMP, id LONG)" % t)
        out["ins"] = ex(c, "INSERT INTO %s VALUES ('2020-01-01 00:00:00',1),('2020-01-02 00:00:00',2)" % t)
        time.sleep(1)
        out["add_expr_tag9"] = ex(c, "ALTER TABLE %s ADD COLUMN d TIMESTAMP DEFAULT now()" % t)
        time.sleep(1)
        out["add_gen_tag10"] = ex(c, "ALTER TABLE %s ADD COLUMN g LONG GENERATED ALWAYS AS (id * 2) STORED" % t)
        time.sleep(1)
        out["leader_sel"] = ex(c, "SELECT id,g FROM %s ORDER BY id" % t)
        out["leader_ins"] = ex(c, "INSERT INTO %s (ts,id) VALUES ('2020-01-03 00:00:00',3)" % t)
        c.close()
    finally:
        time.sleep(1)
        # follower state: alive? readable? data intact?
        try:
            cf = conn(fp, timeout=5)
            t = "of_%s" % tag
            out["follower_sel"] = ex(cf, "SELECT id FROM %s ORDER BY id" % t)
            out["follower_alive"] = True
            cf.close()
        except Exception as e:  # noqa: BLE001
            out["follower_alive"] = False
            out["follower_conn_error"] = repr(e)
        out["follower_log"] = logtail(os.path.join(d, "follower"))
        stop(pf)
        stop(pl)
    return out


def test_journal_reopen(work):
    """Clean and kill -9 reopen after standalone ALTER frames."""
    tag = uuid.uuid4().hex[:6]
    d = os.path.join(work, "journal-" + tag)
    port = 19687
    out = {"case": "ddl_journal_reopen"}
    p, s = start(NEW_BIN, port, d)
    out["start"] = s
    t = "jr_%s" % tag
    try:
        c = conn(port)
        ex(c, "CREATE TABLE %s (ts TIMESTAMP, id LONG, v LONG)" % t)
        ex(c, "INSERT INTO %s VALUES ('2020-01-01 00:00:00',1,5)" % t)
        out["add_ck"] = ex(c, "ALTER TABLE %s ADD CONSTRAINT ck CHECK (v>0)" % t)
        out["rename"] = ex(c, "ALTER TABLE %s RENAME TO %s_r" % (t, t))
        out["add_gen"] = ex(c, "ALTER TABLE %s_r ADD COLUMN g LONG GENERATED ALWAYS AS (v*2) STORED" % t)
        c.close()
    finally:
        kill9(p)
    p2, s2 = start(NEW_BIN, port, d)
    out["reopen"] = s2
    try:
        c = conn(port)
        out["sel"] = ex(c, "SELECT id,v,g FROM %s_r" % t)
        out["ins_bad"] = ex(c, "INSERT INTO %s_r (ts,id,v) VALUES ('2020-01-01 00:00:00',2,-1)" % t)
        out["ins_ok"] = ex(c, "INSERT INTO %s_r (ts,id,v) VALUES ('2020-01-01 00:00:00',3,4)" % t)
        out["sel2"] = ex(c, "SELECT id,v,g FROM %s_r ORDER BY id" % t)
        c.close()
    finally:
        stop(p2)
    out["log"] = logtail(d)
    return out


def main():
    work = WORK
    os.makedirs(work, exist_ok=True)
    out = {}
    for name, fn in (("old_to_new", test_old_to_new), ("new_to_old", test_new_to_old),
                     ("old_follower", test_old_follower_tags), ("journal", test_journal_reopen)):
        try:
            out[name] = fn(work)
        except Exception as e:  # noqa: BLE001
            out[name] = {"error": repr(e)}
        print("done", name, flush=True)
    text = json.dumps(out, indent=1, default=str)
    p = os.path.expanduser("~/bench/wt-review-constraints2-srv/compat.out")
    with open(p, "w") as f:
        f.write(text)
    print("WROTE", p)
    return 0


if __name__ == "__main__":
    sys.exit(main())

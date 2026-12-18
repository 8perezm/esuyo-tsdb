#!/usr/bin/env python3
"""Independent rolling-upgrade / mixed-version check (review-snap2).

Old = pristine-main-f534fec build (PROTO_VERSION 5), New = this branch (v6).
Both directions of add-node must refuse cleanly with a version message, no
panic, no partial state. A same-version add-node is the positive control.

Usage: rolling_compat.py <new-bin> <old-bin> <root>
"""
import os
import shutil
import subprocess
import sys
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

NEW, OLD, ROOT = sys.argv[1:4]
SECRET = os.path.join(ROOT, "secret")


def start(binpath, tag, pg, ra, nid, peers):
    d = os.path.join(ROOT, tag)
    log = os.path.join(ROOT, tag + ".log")
    args = [binpath, "--data-dir", d, "--listen", f"127.0.0.1:{pg}",
            "--raft-id", str(nid)]
    for p, pp, pr in peers:
        args += ["--raft-peer", f"{p}=127.0.0.1:{pp}@127.0.0.1:{pr}"]
    args += ["--repl-listen", f"127.0.0.1:{ra}", "--auth", "trust",
             "--cluster-secret-file", SECRET]
    f = open(log, "ab")
    return subprocess.Popen(args, stdout=f, stderr=subprocess.STDOUT, start_new_session=True)


def waitpg(port, timeout=90):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                                 connect_timeout=2) as c:
                c.execute("SELECT 1")
            return True
        except Exception:
            time.sleep(0.5)
    return False


def stop(p):
    if p and p.poll() is None:
        try:
            os.killpg(os.getpgid(p.pid), 15)
            p.wait(timeout=20)
        except Exception:
            try:
                os.killpg(os.getpgid(p.pid), 9)
            except Exception:
                pass


def q(port, sql):
    try:
        with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                             connect_timeout=5) as c:
            return c.execute(sql).fetchone()[0]
    except Exception as e:
        return f"ERR {type(e).__name__}: {str(e)[:60]}"


def case(label, leader_bin, follower_bin, expect_refuse, pg, ra):
    for t in ("L", "F"):
        shutil.rmtree(os.path.join(ROOT, label + t), ignore_errors=True)
    fpg, fra = pg + 2, ra + 2
    lpeers = [(1, pg, ra)]
    fpeers = [(1, pg, ra), (2, fpg, fra)]
    lp = start(leader_bin, label + "L", pg, ra, 1, lpeers)
    print(f"{label} leader_up={waitpg(pg)}", flush=True)
    # Wait until the single voter has elected itself before writing.
    t0 = time.time()
    while time.time() - t0 < 40:
        try:
            with psycopg.connect(f"host=127.0.0.1 port={pg} user=esuyo dbname=esuyo",
                                 autocommit=True) as c:
                c.execute("CREATE TABLE t (id LONG, v TEXT)")
                c.execute("INSERT INTO t VALUES (1, 'x')")
            break
        except Exception:
            time.sleep(1)
    fp = start(follower_bin, label + "F", fpg, fra, 2, fpeers)
    time.sleep(5)
    r = subprocess.run([leader_bin, "admin", "--addr", f"127.0.0.1:{ra}",
                        "--cluster-secret-file", SECRET, "add-node", f"2=127.0.0.1:{ra+2}"],
                       capture_output=True, text=True, timeout=90)
    out = (r.stdout + r.stderr).replace("\n", " ")[:300]
    llog = open(os.path.join(ROOT, label + "L.log"), errors="replace").read()
    flog = open(os.path.join(ROOT, label + "F.log"), errors="replace").read()
    ver = [x for x in (llog + "\n" + flog).splitlines()
           if "protocol version" in x or "unsupported replication protocol" in x]
    panics = [x for x in (llog + "\n" + flog).splitlines() if "panicked" in x.lower()]
    frows = q(fpg, "SELECT COUNT(*) FROM t") if waitpg(fpg, 10) else "DOWN"
    print(f"{label} addnode_rc={r.returncode} out={out!r}", flush=True)
    print(f"{label} version_msgs={len(ver)} sample={ver[:2]}", flush=True)
    print(f"{label} panics={len(panics)} leader_rows={q(pg,'SELECT COUNT(*) FROM t')} "
          f"follower_rows={frows}", flush=True)
    if expect_refuse:
        print(f"{label} REFUSAL_OK={r.returncode != 0 and len(ver) > 0 and not panics}", flush=True)
    else:
        print(f"{label} CONTROL_OK={r.returncode == 0 and not panics}", flush=True)
    stop(fp)
    stop(lp)
    time.sleep(2)


def main():
    if os.path.exists(ROOT):
        shutil.rmtree(ROOT)
    os.makedirs(ROOT)
    with open(SECRET, "w") as f:
        f.write("rolling-compat-secret\n")
    case("same_new", NEW, NEW, False, 23860, 23861)
    case("oldL_newF", OLD, NEW, True, 23864, 23865)
    case("newL_oldF", NEW, OLD, True, 23868, 23869)
    print("ROLLING_DONE", flush=True)


if __name__ == "__main__":
    main()

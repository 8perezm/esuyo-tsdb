#!/usr/bin/env python3
"""Arm 1 (snap2): wiped-follower recovery stall reproducer.

Mirrors the round-1 D3/D3b ordering that stalled >5 min:
  1. Leader alone loads N single-row INSERTs (>>5000 raft entries,
     so the 5000-entry snapshot policy fires and the log purges).
  2. Follower joins as a normal member and catches up.
  3. Both stop; follower dir is WIPED; leader restarts alone
     (D3 ordering — the leader-restart variant that stalled).
  4. Wiped follower starts; we poll up to OBSERVE_SECS for it to
     reach the leader's row count.
On stall we capture diagnostics on OUR follower pid only:
`strace -f -p <pid>` for 25s, /proc/<pid>/task/*/wchan+stat,
.snapshots listing, and both log tails — then stop our processes.

Usage: arm1_stall_repro.py <bin> <root> [n_inserts] [observe_secs] [small|big]
big mode: COPY-loads 3M wide rows (~600MiB) + n_inserts single-row
w inserts (entry-count driver), count target = 3M wide rows.
Prints ARM1_RESULT caught_up=<bool> ...
"""
import os
import shutil
import signal
import subprocess
import sys
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

BIN = sys.argv[1]
ROOT = sys.argv[2]
N_INS = int(sys.argv[3]) if len(sys.argv) > 3 else 12000
OBSERVE = int(sys.argv[4]) if len(sys.argv) > 4 else 330
MODE = sys.argv[5] if len(sys.argv) > 5 else "small"
import hashlib  # noqa: E402
BIG_ROWS = 3_000_000
JOINT_ROWS = 7_500_000
WANT = (
    JOINT_ROWS - JOINT_ROWS // 10
    if MODE == "jointbig"
    else BIG_ROWS
    if MODE == "big"
    else N_INS
)
INIT_TIMEOUT = 900 if MODE in ("big", "jointbig") else 300
PG1, R1, PG2, R2 = 23600, 23601, 23602, 23603  # fence1 port range (snap2 used 23220s)
PEER1 = f"1=127.0.0.1:{PG1}@127.0.0.1:{R1}"
PEER2 = f"2=127.0.0.1:{PG2}@127.0.0.1:{R2}"
n1 = os.path.join(ROOT, "n1")
n2 = os.path.join(ROOT, "n2")
secret = os.path.join(ROOT, "secret")
L1 = os.path.join(ROOT, "n1.log")
L2 = os.path.join(ROOT, "n2.log")
PAYLOAD = "x" * 512


def start(args, log, env_extra=None):
    env = dict(os.environ)
    if env_extra:
        env.update(env_extra)
    f = open(log, "ab")
    return subprocess.Popen(
        args, stdout=f, stderr=subprocess.STDOUT, start_new_session=True, env=env
    )


def kill9_own(p, label):
    print(f"KILL9 {label} pid={p.pid}", flush=True)
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGKILL)
    except Exception:
        try:
            p.kill()
        except Exception:
            pass
    try:
        p.wait(timeout=10)
    except Exception:
        pass


def term_own(p, label=""):
    if p.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        p.wait(timeout=20)
    except Exception:
        kill9_own(p, label or "term-fallback")


def wait_pg(port, timeout=180):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with psycopg.connect(
                f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                connect_timeout=2,
            ) as c:
                c.execute("SELECT 1")
            return True
        except Exception:
            time.sleep(0.7)
    return False


def count_rows(port, table="wide"):
    try:
        with psycopg.connect(
            f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo", connect_timeout=5
        ) as c:
            return c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    except Exception as e:
        return f"ERR {type(e).__name__}: {e}"


def snap_listing(root):
    d = os.path.join(root, ".snapshots")
    out = []
    if os.path.isdir(d):
        for fn in sorted(os.listdir(d)):
            p = os.path.join(d, fn)
            try:
                out.append(f"{fn}={os.path.getsize(p)}")
            except OSError:
                out.append(f"{fn}=?")
    return ",".join(out[:6]) or "(none)"


def diag(pid, label):
    print(f"DIAG[{label}] follower pid={pid}", flush=True)
    # /proc wchan + stat per thread (own pid only)
    try:
        for tid in sorted(os.listdir(f"/proc/{pid}/task")):
            try:
                w = open(f"/proc/{pid}/task/{tid}/wchan").read().strip()
            except OSError:
                w = "?"
            try:
                comm = open(f"/proc/{pid}/task/{tid}/comm").read().strip()
            except OSError:
                comm = "?"
            print(f"DIAG[{label}] tid={tid} comm={comm} wchan={w}", flush=True)
    except OSError as e:
        print(f"DIAG[{label}] /proc failed: {e}", flush=True)
    # strace 25s on our own pid
    strace_out = os.path.join(ROOT, f"strace-{label}.txt")
    try:
        r = subprocess.run(
            ["timeout", "25", "strace", "-f", "-p", str(pid), "-o", strace_out],
            capture_output=True, text=True, timeout=60,
        )
        print(f"DIAG[{label}] strace rc={r.returncode}", flush=True)
    except Exception as e:
        print(f"DIAG[{label}] strace failed: {e}", flush=True)
    try:
        lines = open(strace_out, errors="replace").read().splitlines()
        print(f"DIAG[{label}] strace_lines={len(lines)}", flush=True)
        for ln in lines[-15:]:
            print(f"DIAG[{label}] strace_tail: {ln[:200]}", flush=True)
    except OSError as e:
        print(f"DIAG[{label}] strace read failed: {e}", flush=True)
    for name, path in (("n1.log", L1), ("n2.log", L2)):
        try:
            tail = open(path, errors="replace").read().splitlines()[-8:]
            for ln in tail:
                print(f"DIAG[{label}] {name}: {ln[:200]}", flush=True)
        except OSError as e:
            print(f"DIAG[{label}] {name} unreadable: {e}", flush=True)


def leader_args():
    return [
        BIN, "--data-dir", n1, "--listen", f"127.0.0.1:{PG1}",
        "--raft-id", "1", "--raft-peer", PEER1,
        "--repl-listen", f"127.0.0.1:{R1}",
        "--auth", "trust", "--cluster-secret-file", secret,
    ]


def follower_args():
    return [
        BIN, "--data-dir", n2, "--listen", f"127.0.0.1:{PG2}",
        "--raft-id", "2", "--raft-peer", PEER1, "--raft-peer", PEER2,
        "--repl-listen", f"127.0.0.1:{R2}",
        "--auth", "trust", "--cluster-secret-file", secret,
    ]


def main():
    if os.path.exists(ROOT):
        shutil.rmtree(ROOT)
    os.makedirs(ROOT)
    with open(secret, "w") as f:
        f.write("arm1-stall-repro-secret\n")
    env = {"ESUYO_SNAPSHOT_CHUNK_BYTES": "65536"}
    p1 = start(leader_args() + (["--raft-peer", PEER2] if MODE == "jointbig" else []), L1, env)
    print(f"ARM1 leader pid={p1.pid} pg_ready={wait_pg(PG1)}", flush=True)
    p2 = None
    if MODE == "jointbig":
        p2 = start(follower_args(), L2)
        print(f"ARM1 joint follower pid={p2.pid} pg_ready={wait_pg(PG2)}", flush=True)
    t0 = time.time()
    with psycopg.connect(
        f"host=127.0.0.1 port={PG1} user=esuyo dbname=esuyo", connect_timeout=10,
        autocommit=(MODE in ("big", "jointbig")),
    ) as c:
        if MODE in ("big", "jointbig"):
            c.execute("CREATE TABLE wide (ts TIMESTAMP, sym SYMBOL, n LONG, s TEXT)")
            c.execute("CREATE TABLE w (id LONG)")
            c.commit()
            copy_rows = JOINT_ROWS if MODE == "jointbig" else BIG_ROWS
            with c.cursor().copy("COPY wide (ts, sym, n, s) FROM STDIN") as cp:
                for i in range(copy_rows):
                    p = (hashlib.md5(str(i).encode()).hexdigest() * 6)[:192]
                    cp.write_row((f"2026-12-11 10:{(i // 60) % 60:02d}:{i % 60:02d}",
                                  f"SYM{i % 2000:04d}", i, p))
            c.commit()
            print(f"ARM1 big COPY done elapsed={time.time()-t0:.0f}s "
                  f"leader_wide={count_rows(PG1)}", flush=True)
            if MODE == "jointbig":
                c.execute("DELETE FROM wide WHERE n % 10 = 0")
                print(f"ARM1 joint DELETE done elapsed={time.time()-t0:.0f}s "
                      f"leader_wide={count_rows(PG1)} want={WANT}", flush=True)
            for i in range(N_INS):
                # fence1 harness hardening (snap2's run died here):
                # a 4s write timeout during DELETE apply leaves the
                # outcome unknown; retry the same row. Duplicate w
                # rows are harmless (w only drives log entry count).
                for _try in range(30):
                    try:
                        c.execute("INSERT INTO w VALUES (%s)", (i,))
                        c.commit()
                        break
                    except Exception as e:
                        print(f"ARM1 w insert {i} retry: {type(e).__name__}", flush=True)
                        c.rollback()
                        time.sleep(2)
                else:
                    raise RuntimeError(f"w insert {i} never acked")
                if (i + 1) % 2000 == 0:
                    print(f"ARM1 loaded w {i+1}/{N_INS} elapsed={time.time()-t0:.0f}s", flush=True)
        else:
            c.execute("CREATE TABLE wide (ts TIMESTAMP, n LONG, s TEXT)")
            c.commit()
            for i in range(N_INS):
                c.execute(
                    "INSERT INTO wide VALUES ('2026-12-11 10:00:00', %s, %s)",
                    (i, PAYLOAD + str(i)),
                )
                c.commit()
                if (i + 1) % 2000 == 0:
                    print(f"ARM1 loaded {i+1}/{N_INS} elapsed={time.time()-t0:.0f}s", flush=True)
    print(f"ARM1 load done leader_count={count_rows(PG1)} elapsed={time.time()-t0:.0f}s", flush=True)

    if MODE == "jointbig":
        print(f"ARM1 joint follower already member pid={p2.pid}", flush=True)
    else:
        p2 = start(follower_args(), L2)
        print(f"ARM1 follower pid={p2.pid} pg_ready={wait_pg(PG2)}", flush=True)
        r = subprocess.run([BIN, "admin", "--addr", f"127.0.0.1:{R1}",
                            "--cluster-secret-file", secret, "add-node", f"2=127.0.0.1:{R2}"],
                           capture_output=True, text=True, timeout=300)
        print(f"ARM1 add-node rc={r.returncode} {(r.stdout+r.stderr).strip()[-140:]!r}", flush=True)
    t1 = time.time()
    ok = False
    while time.time() - t1 < INIT_TIMEOUT:
        if count_rows(PG2) == WANT:
            ok = True
            break
        time.sleep(3)
    print(f"ARM1 initial catchup ok={ok} elapsed={time.time()-t1:.0f}s "
          f"follower={count_rows(PG2)}", flush=True)
    if not ok:
        print("ARM1_RESULT phase=initial-catchup FAILED (cannot proceed)", flush=True)
        diag(p2.pid, "initial")
        term_own(p2, "follower"); term_own(p1, "leader")
        return

    term_own(p2, "follower-stop")
    term_own(p1, "leader-stop")
    shutil.rmtree(n2)
    print("ARM1 wiped follower; restarting leader alone (D3 ordering)", flush=True)
    p1 = start(leader_args(), L1, env)
    print(f"ARM1 leader-restart pid={p1.pid} pg_ready={wait_pg(PG1, 180)}", flush=True)
    p2 = start(follower_args(), L2)
    print(f"ARM1 wiped-follower pid={p2.pid} pg_ready={wait_pg(PG2, 120)} "
          f"snapshots={snap_listing(n2)}", flush=True)

    t2 = time.time()
    caught = False
    last = None
    while time.time() - t2 < OBSERVE:
        gw = count_rows(PG2)
        last = gw
        if gw == WANT:
            caught = True
            break
        el = time.time() - t2
        if int(el) % 30 < 6:
            txt1 = open(L1, errors="replace").read() if os.path.exists(L1) else ""
            txt2 = open(L2, errors="replace").read() if os.path.exists(L2) else ""
            print(f"ARM1 poll t={el:.0f}s follower={gw} leader={count_rows(PG1)} "
                  f"installs={txt2.count('transfer complete')} "
                  f"leader_stream_fails={txt1.count('snapshot stream attempt')} "
                  f"follower_snaps=[{snap_listing(n2)}]", flush=True)
        time.sleep(5)
    print(f"ARM1_RESULT caught_up={caught} want={WANT} last_follower={last} mode={MODE} "
          f"bin={BIN}", flush=True)
    if not caught:
        diag(p2.pid, "stall")
    term_own(p2, "follower-final")
    term_own(p1, "leader-final")
    print("ARM1_DONE", flush=True)


if __name__ == "__main__":
    main()

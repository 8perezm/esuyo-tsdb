#!/usr/bin/env python3
"""Snap1 proofs v2 on dev-03 with the NEW binary (per-phase clusters).

Usage: proof_new.py <new-bin> <pristine-bin> <base> <target_mib> [grow_mib]

  H-neg   own tiny cluster: pristine (v5) follower vs new leader fails closed
          (leader log must show REFUSING mixed-version).
  F-neg   own tiny cluster: 3s install delay vs 1s leader install timeout
          must NOT catch up.
  MAIN    600MiB leader, admin snapshot (log purge), clean leader restart
          (corrupt-once + 256KiB chunks), follower delay 3s, concurrent
          writer, kill -9 follower mid-transfer x3 -> catches up (rows equal,
          follower WAL small = snapshot path, transfer-complete log lines,
          leader RSS HWM delta vs bound).
  E       wipe follower, recovery snapshot, kill -9 leader mid-transfer,
          restart leader -> catches up.
  A2      grow (+grow_mib), admin snapshot, wipe follower, recovery -> catches up.
  V       offline `admin verify-data` rc per root + one file sha256 compare.
"""
import hashlib
import os
import shutil
import signal
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.expanduser("~/bench/pyclient"))
import psycopg  # noqa

NEW_BIN = sys.argv[1]
OLD_BIN = sys.argv[2]
BASE = sys.argv[3]
TARGET_MIB = int(sys.argv[4]) if len(sys.argv) > 4 else 600
GROW_MIB = int(sys.argv[5]) if len(sys.argv) > 5 else 0
PG1, R1, PG2, R2 = 23220, 23221, 23222, 23223
COLS = 12
PEER1 = f"1=127.0.0.1:{PG1}@127.0.0.1:{R1}"
PEER2 = f"2=127.0.0.1:{PG2}@127.0.0.1:{R2}"


def start(args, log, env_extra=None):
    env = dict(os.environ)
    if env_extra:
        env.update(env_extra)
    f = open(log, "ab")
    return subprocess.Popen(args, stdout=f, stderr=subprocess.STDOUT,
                            start_new_session=True, env=env)


def kill9(p, label):
    if p is None:
        return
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


def term(p, label=""):
    if p is None:
        return
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        p.wait(timeout=15)
    except Exception:
        kill9(p, label + " (term timeout)")


def wait_pg(port, timeout=300):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                                 connect_timeout=2) as c:
                c.execute("SELECT 1")
            return True
        except Exception:
            time.sleep(1)
    return False


def wait_write_ready(port, table="w", timeout=600):
    """Probe with a real write (insert+delete a sentinel) until leader accepts."""
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                                 autocommit=True, connect_timeout=5) as c:
                c.execute(f"INSERT INTO {table} VALUES (-999999)")
                c.execute(f"DELETE FROM {table} WHERE v = -999999")
            return True
        except Exception:
            time.sleep(2)
    return False


def count_rows(port, table):
    try:
        with psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo",
                             connect_timeout=5) as c:
            return c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    except Exception as e:
        return f"ERR {e}"


def rss_hwm_kb(pid):
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except FileNotFoundError:
        return -1
    return -1


def dir_bytes(root, skip=("wal", ".snapshots")):
    tot = 0
    for dp, dns, fns in os.walk(root):
        if os.path.samefile(dp, root):
            for s in skip:
                if s in dns:
                    dns.remove(s)
        for fn in fns:
            try:
                tot += os.path.getsize(os.path.join(dp, fn))
            except OSError:
                pass
    return tot


def wal_bytes(root):
    return dir_bytes(root, skip=(".snapshots",)) - dir_bytes(root)


def leader_args(n1, secret):
    return [NEW_BIN, "--data-dir", n1, "--listen", f"127.0.0.1:{PG1}",
            "--raft-id", "1", "--raft-peer", PEER1,
            "--repl-listen", f"127.0.0.1:{R1}",
            "--auth", "trust", "--cluster-secret-file", secret]


def follower_args(binpath, n2, secret):
    return [binpath, "--data-dir", n2, "--listen", f"127.0.0.1:{PG2}",
            "--raft-id", "2", "--raft-peer", PEER1, "--raft-peer", PEER2,
            "--repl-listen", f"127.0.0.1:{R2}",
            "--auth", "trust", "--cluster-secret-file", secret]


def admin(secret, args, timeout=300, binpath=None):
    cmd = [binpath or NEW_BIN, "admin", "--addr", f"127.0.0.1:{R1}",
           "--cluster-secret-file", secret] + args
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return r.returncode, (r.stdout + r.stderr).strip()[-300:]
    except subprocess.TimeoutExpired:
        return -99, "admin subprocess timeout"


def poll_catchup(port, table, want, timeout=1200, label=""):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        got = count_rows(port, table)
        last = got
        if got == want:
            print(f"CATCHUP_OK {label} N={want} elapsed={time.time()-t0:.1f}s", flush=True)
            return True
        time.sleep(3)
    print(f"CATCHUP_TIMEOUT {label} want={want} last={last}", flush=True)
    return False


def tiny_cluster(phase, follower_bin, follower_env, leader_env, label):
    """One negative-control cluster with a 10-row table. Returns (okfail_dict)."""
    root = os.path.join(BASE, phase)
    secret = os.path.join(root, "secret")
    os.makedirs(root, exist_ok=True)
    open(secret, "w").write("snap1-proof-secret\n")
    n1, n2 = os.path.join(root, "n1"), os.path.join(root, "n2")
    L1, L2 = os.path.join(root, "n1.log"), os.path.join(root, "n2.log")
    p1 = start(leader_args(n1, secret), L1, leader_env)
    print(f"[{phase}] leader pid={p1.pid} pg_ready={wait_pg(PG1)}", flush=True)
    with psycopg.connect(f"host=127.0.0.1 port={PG1} user=esuyo dbname=esuyo",
                         autocommit=True) as conn:
        t_end = time.time() + 180
        while True:
            try:
                conn.execute("CREATE TABLE t (ts TIMESTAMP, v BIGINT)")
                break
            except Exception as e:
                if time.time() > t_end:
                    raise
                time.sleep(2)
        for i in range(10):
            conn.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', %s)", (i,))
    rc, out = admin(secret, ["snapshot"], timeout=120)
    print(f"[{phase}] snapshot rc={rc} {out!r}", flush=True)
    p2 = start(follower_args(follower_bin, n2, secret), L2, follower_env)
    print(f"[{phase}] follower pid={p2.pid} pg_ready={wait_pg(PG2)}", flush=True)
    time.sleep(3)
    rc, out = admin(secret, ["add-node", f"2=127.0.0.1:{R2}"], timeout=90)
    got = count_rows(PG2, "t")
    print(f"NEG_{label} rc={rc} out={out!r} follower_rows={got} want=10", flush=True)
    # give replication a bounded grace window (it must NOT reach 10 in neg controls;
    # for F-neg the install timeout should keep retrying without completing)
    time.sleep(25)
    got2 = count_rows(PG2, "t")
    print(f"NEG_{label}_AFTER_GRACE follower_rows={got2}", flush=True)
    l1txt = open(L1, errors="replace").read() if os.path.exists(L1) else ""
    l2txt = open(L2, errors="replace").read() if os.path.exists(L2) else ""
    print(f"[{phase}] leader_refused_mixed={l1txt.count('REFUSING mixed-version')} "
          f"leader_stream_fails={l1txt.count('snapshot stream attempt')} "
          f"follower_crc={l2txt.count('crc mismatch')} "
          f"follower_installed={l2txt.count('transfer complete')}", flush=True)
    term(p2, phase + "/follower")
    term(p1, phase + "/leader")
    time.sleep(2)
    return {"rc": rc, "got": got, "got2": got2, "l1": l1txt, "l2": l2txt}


def main():
    if os.path.exists(BASE):
        shutil.rmtree(BASE)
    os.makedirs(BASE)

    # ---------- H-neg ----------
    tiny_cluster("clusH", OLD_BIN, None, None, "H_OLD_FOLLOWER")

    # ---------- F-neg ----------
    tiny_cluster("clusF", NEW_BIN,
                 {"ESUYO_SNAPSHOT_INSTALL_DELAY_MS": "3000"},
                 {"ESUYO_INSTALL_SNAPSHOT_TIMEOUT_MS": "1000",
                  "ESUYO_SNAPSHOT_CHUNK_BYTES": "262144"},
                 "F_SLOW_INSTALL")

    # ---------- MAIN ----------
    root = os.path.join(BASE, "main")
    os.makedirs(root)
    secret = os.path.join(root, "secret")
    open(secret, "w").write("snap1-proof-secret\n")
    n1, n2 = os.path.join(root, "n1"), os.path.join(root, "n2")
    L1, L2 = os.path.join(root, "n1.log"), os.path.join(root, "n2.log")
    p1 = start(leader_args(n1, secret), L1)
    print(f"[main] leader(loading) pid={p1.pid} pg_ready={wait_pg(PG1)}", flush=True)
    colnames = ", ".join(["ts"] + [f"c{i}" for i in range(COLS)])
    with psycopg.connect(f"host=127.0.0.1 port={PG1} user=esuyo dbname=esuyo",
                         autocommit=True) as conn:
        ddl = ("CREATE TABLE wide (ts TIMESTAMP, " +
               ", ".join(f"c{i} DOUBLE" for i in range(COLS)) + ")")
        t_end = time.time() + 300
        while True:
            try:
                conn.execute(ddl)
                break
            except Exception as e:
                if time.time() > t_end:
                    raise
                print(f"create retry: {e}", flush=True)
                time.sleep(2)
        conn.execute("CREATE TABLE w (v BIGINT)")
        row_bytes = 8 + COLS * 8
        rows_per_day = (TARGET_MIB * 1024 * 1024 // 3) // row_bytes
        total = 0
        t0 = time.time()
        for day in (11, 12, 13):
            with conn.cursor() as cur:
                with cur.copy(f"COPY wide ({colnames}) FROM STDIN") as cp:
                    for cs in range(0, rows_per_day, 100000):
                        lines = []
                        for i in range(cs, min(cs + 100000, rows_per_day)):
                            vals = "\t".join([f"2026-12-{day} 10:00:00"] +
                                             [f"{(i % 1000) + j}.5" for j in range(COLS)])
                            lines.append(vals)
                        cp.write("\n".join(lines) + "\n")
                        total += len(lines)
            print(f"day {day} copied total={total} elapsed={time.time()-t0:.1f}s", flush=True)
        conn.execute("DELETE FROM wide WHERE c0 < 5.0")
        conn.execute("UPDATE wide SET c1 = c1 + 1.0 WHERE c0 < 3.0")
        want_rows = conn.execute("SELECT COUNT(*) FROM wide").fetchone()[0]
    sz = dir_bytes(n1)
    print(f"DATA_BYTES_EXCL_WAL={sz} ({sz/1048576:.1f} MiB) LIVE_ROWS={want_rows}", flush=True)
    rc, out = admin(secret, ["snapshot"], timeout=300)
    print(f"[main] admin snapshot rc={rc} {out!r}", flush=True)
    time.sleep(5)
    print(f"[main] leader WAL bytes after snapshot={wal_bytes(n1)}", flush=True)

    # clean restart: corrupt-once armed, default install timeout, 256KiB chunks
    kill9(p1, "leader-main-restart")
    time.sleep(2)
    p1 = start(leader_args(n1, secret), L1, {
        "ESUYO_SNAPSHOT_CORRUPT_CHUNK_ONCE": "1",
        "ESUYO_SNAPSHOT_CHUNK_BYTES": "262144",
    })
    print(f"[main] leader(pid={p1.pid}) pg_ready={wait_pg(PG1)}", flush=True)
    wr = wait_write_ready(PG1)
    print(f"[main] leader write-ready={wr}", flush=True)
    rss_before = rss_hwm_kb(p1.pid)
    print(f"LEADER_RSS_HWM_BEFORE_KB={rss_before}", flush=True)

    stop_writer = threading.Event()
    wstats = {"acked": 0, "lat_ms": [], "errs": 0}

    def writer():
        conn = None
        i = 0
        while not stop_writer.is_set():
            try:
                if conn is None:
                    conn = psycopg.connect(f"host=127.0.0.1 port={PG1} user=esuyo dbname=esuyo",
                                           autocommit=True, connect_timeout=10)
                t0 = time.time()
                conn.execute("INSERT INTO w VALUES (%s)", (i,))
                wstats["lat_ms"].append((time.time() - t0) * 1000.0)
                wstats["acked"] += 1
                i += 1
            except Exception:
                wstats["errs"] += 1
                try:
                    if conn is not None:
                        conn.close()
                except Exception:
                    pass
                conn = None
                time.sleep(0.5)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    p2 = start(follower_args(NEW_BIN, n2, secret), L2,
               {"ESUYO_SNAPSHOT_INSTALL_DELAY_MS": "3000"})
    print(f"[main] follower pid={p2.pid} pg_ready={wait_pg(PG2)}", flush=True)
    time.sleep(3)
    wth = threading.Thread(target=writer, daemon=True)
    wth.start()
    time.sleep(3)
    print(f"WRITER_BASELINE_ACKED={wstats['acked']}", flush=True)

    addnode_result = {}

    def do_addnode():
        addnode_result["rc"], addnode_result["out"] = admin(
            secret, ["add-node", f"2=127.0.0.1:{R2}"], timeout=1200)

    ath = threading.Thread(target=do_addnode, daemon=True)
    t_transfer = time.time()
    ath.start()
    for idx, delay in enumerate((4, 8, 14), start=1):
        time.sleep(delay)
        if not ath.is_alive():
            print(f"KILL_D_{idx} skipped: add-node thread finished", flush=True)
            continue
        kill9(p2, f"follower-D{idx}")
        time.sleep(2)
        p2 = start(follower_args(NEW_BIN, n2, secret), L2,
                   {"ESUYO_SNAPSHOT_INSTALL_DELAY_MS": "3000"})
        print(f"[main] follower(D{idx} restart) pid={p2.pid} pg_ready={wait_pg(PG2)}", flush=True)
    ath.join(timeout=1200)
    print(f"ADDNODE_RC={addnode_result.get('rc')} out={addnode_result.get('out')!r} "
          f"elapsed={time.time()-t_transfer:.1f}s", flush=True)
    ok = poll_catchup(PG2, "wide", want_rows, timeout=1200, label="main-wide")
    print(f"PROOF_A_600MIB_CATCHUP={'OK' if ok else 'FAIL'} N={want_rows}", flush=True)
    time.sleep(8)  # let the final install's lagging writes settle/applied catch up
    stop_writer.set()
    wth.join(timeout=30)
    acked = wstats["acked"]
    lats = sorted(wstats["lat_ms"]) or [0.0]
    p99 = lats[min(len(lats) - 1, int(0.99 * len(lats)))]
    elapsed_w = max(time.time() - t_transfer, 0.001)
    print(f"PROOF_C_WRITER acked={acked} errs={wstats['errs']} "
          f"rate={acked/elapsed_w:.1f}/s p99_ms={p99:.1f} max_ms={lats[-1]:.1f} "
          f"during_s={elapsed_w:.1f}", flush=True)
    okw = poll_catchup(PG2, "w", acked, timeout=600, label="main-writer-table")
    print(f"PROOF_C_NO_ACKED_LOSS={'OK' if okw else 'FAIL'} N={acked}", flush=True)
    rss_after = rss_hwm_kb(p1.pid)
    print(f"PROOF_B_RSS leader_hwm_before_kb={rss_before} after_kb={rss_after} "
          f"delta_kib={rss_after-rss_before}", flush=True)
    print(f"[main] follower WAL bytes={wal_bytes(n2)} (small => snapshot path, not log replay)",
          flush=True)

    # ---------- E ----------
    kill9(p2, "follower-Esetup")
    if os.path.exists(n2):
        shutil.rmtree(n2)
    kill9(p1, "leader-Esetup")
    time.sleep(2)
    p1 = start(leader_args(n1, secret), L1, {"ESUYO_SNAPSHOT_CHUNK_BYTES": "65536"})
    print(f"[E] leader pid={p1.pid} pg_ready={wait_pg(PG1)} write_ready={wait_write_ready(PG1)}",
          flush=True)
    p2 = start(follower_args(NEW_BIN, n2, secret), L2)
    print(f"[E] follower pid={p2.pid} pg_ready={wait_pg(PG2)}", flush=True)
    time.sleep(5)
    kill9(p1, "leader-mid-transfer-E")
    time.sleep(3)
    p1 = start(leader_args(n1, secret), L1, {"ESUYO_SNAPSHOT_CHUNK_BYTES": "65536"})
    print(f"[E] leader(restart) pid={p1.pid} pg_ready={wait_pg(PG1)}", flush=True)
    okE = poll_catchup(PG2, "wide", want_rows, timeout=1500, label="E-wide")
    print(f"PROOF_E_LEADER_KILL_REELECT={'OK' if okE else 'FAIL'} N={want_rows}", flush=True)

    # ---------- A2 ----------
    if GROW_MIB > 0:
        row_bytes = 8 + COLS * 8
        rows_day = (GROW_MIB * 1024 * 1024) // row_bytes
        with psycopg.connect(f"host=127.0.0.1 port={PG1} user=esuyo dbname=esuyo",
                             autocommit=True) as conn:
            with conn.cursor() as cur:
                with cur.copy(f"COPY wide ({colnames}) FROM STDIN") as cp:
                    for cs in range(0, rows_day, 100000):
                        lines = []
                        for i in range(cs, min(cs + 100000, rows_day)):
                            vals = "\t".join(["2026-12-14 10:00:00"] +
                                             [f"{(i % 1000) + j}.5" for j in range(COLS)])
                            lines.append(vals)
                        cp.write("\n".join(lines) + "\n")
            want_rows = conn.execute("SELECT COUNT(*) FROM wide").fetchone()[0]
        rc, out = admin(secret, ["snapshot"], timeout=600)
        print(f"[A2] grown snapshot rc={rc} {out!r}", flush=True)
        time.sleep(5)
        sz = dir_bytes(n1)
        print(f"GROWN DATA_BYTES_EXCL_WAL={sz} ({sz/1048576:.1f} MiB) LIVE_ROWS={want_rows}",
              flush=True)
        kill9(p2, "follower-A2setup")
        if os.path.exists(n2):
            shutil.rmtree(n2)
        p2 = start(follower_args(NEW_BIN, n2, secret), L2)
        print(f"[A2] follower pid={p2.pid} pg_ready={wait_pg(PG2)}", flush=True)
        okA2 = poll_catchup(PG2, "wide", want_rows, timeout=1800, label="A2-wide")
        print(f"PROOF_A2_GROWN_CATCHUP={'OK' if okA2 else 'FAIL'} N={want_rows} bytes={sz}",
              flush=True)
        okw2 = poll_catchup(PG2, "w", acked, timeout=600, label="A2-w")
        print(f"PROOF_A2_WRITER_TABLE={'OK' if okw2 else 'FAIL'} N={acked}", flush=True)
        print(f"[A2] follower WAL bytes={wal_bytes(n2)}", flush=True)

    for name, path in (("leader", L1), ("follower", L2)):
        txt = open(path, errors="replace").read() if os.path.exists(path) else ""
        print(f"LOG_EVIDENCE {name}: crc_mismatch={txt.count('crc mismatch')} "
              f"stream_attempt_fail={txt.count('snapshot stream attempt')} "
              f"transfer_complete={txt.count('transfer complete')} "
              f"refusing_mixed={txt.count('REFUSING mixed-version')}", flush=True)

    term(p2, "follower-final")
    term(p1, "leader-final")
    for label, rootd in (("n1", n1), ("n2", n2)):
        try:
            r = subprocess.run([NEW_BIN, "admin", "verify-data", rootd],
                               capture_output=True, text=True, timeout=900)
            tail = (r.stdout + r.stderr).strip().splitlines()
            print(f"VERIFY_DATA {label} rc={r.returncode} tail={tail[-3:] if tail else []}",
                  flush=True)
        except Exception as e:
            print(f"VERIFY_DATA {label} EXC {e}", flush=True)

    def first_col(rootd):
        for dp, _dns, fns in os.walk(rootd):
            for fn in sorted(fns):
                if ".col" in fn:
                    return os.path.join(dp, fn)
        return None

    f1_, f2_ = first_col(n1), first_col(n2)
    if f1_ and f2_:
        rel1 = os.path.relpath(f1_, n1)
        other = os.path.join(n2, rel1)
        if os.path.exists(other):
            h = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()  # noqa: E731
            print(f"FILE_SHA256 rel={rel1} leader={h(f1_)[:16]} follower={h(other)[:16]} "
                  f"equal={h(f1_) == h(other)}", flush=True)
    print("PROOF_SCRIPT_DONE", flush=True)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Verify operational claims made in OPERATIONS.md / UPGRADING.md /
CLUSTERING.md / SAFE-USE.md against the source constants and, when a
built server binary is given, against live behaviour.

Usage (on a Linux host with a built debug/release server):

    PYTHONPATH=<dir containing psycopg> python3 \
        scripts/doc_checks/check_ops_claims.py \
        --server-bin ./target/debug/esuyo-server \
        --src-dir . --port 24260

Static checks read src/ for: disk format version 2 + marker,
replication protocol version 6, WAL record kinds 20/21/22 and the
later kinds up to 38, backup manifest versions 1-3 accepted, Raft
write-batch env defaults and snapshot policy (5000 logs, batch
32 entries / 256 KiB, snapshot-install timeout default 120 s),
and the auto-vacuum 10 MiB waste floor.

Behavioural checks start a throwaway loopback server and verify:
version()/SHOW esuyo_role, TIMESTAMPTZ/TIME/DATE columns, the
password-policy error (22023 + exact text), metrics endpoints,
offline backup -> verify -> restore round-trip (manifest header,
row equality), verify-data catching a flipped byte, the
`admin cluster` converter on a stopped server, and the Raft
startup refusals (peer list without own id, --wal-sync none /
--ack-mode replicas=1 / --role under --raft-id).

Exits 0 only if every check passes. Prints one PASS/FAIL line per
check and a final count.
"""
import argparse
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

FAILURES = []
PASSES = []


def check(label, ok, detail=""):
    if ok:
        PASSES.append(label)
        print(f"PASS {label}" + (f" :: {detail}" if detail else ""))
    else:
        FAILURES.append(label)
        print(f"FAIL {label}" + (f" :: {detail}" if detail else ""))


def read(path):
    with open(path, encoding="utf-8", errors="replace") as f:
        return f.read()


def static_checks(src):
    types = read(os.path.join(src, "src/types.rs"))
    check("disk format version is 2",
          re.search(r"pub const DISK_FORMAT_VERSION: u32 = 2;", types) is not None)
    check("format marker names V2-or-newer",
          "REQUIRES-V2-OR-NEWER" in types)
    check("unsupported-format refusal tells operator to upgrade all binaries",
          "upgrade all binaries" in types)

    net = read(os.path.join(src, "src/repl/net.rs"))
    check("replication protocol version is 6",
          re.search(r"pub const PROTO_VERSION: u32 = 6;", net) is not None)
    check("handshake refusal is a stop-all upgrade",
          "stop-all upgrade: upgrade every node together" in net)
    check("undecodable-record refusal text exists",
          "mixed-version" in net and "cannot decode a replication record" in net)

    record_dir = os.path.join(src, "src/repl/record")
    record = "\n".join(
        read(os.path.join(record_dir, fn))
        for fn in sorted(os.listdir(record_dir))
        if fn.endswith(".rs"))
    for name, num in [("KIND_COMPRESS_PARTITION", 20), ("KIND_VACUUM_PARTITION", 21),
                      ("KIND_UPDATE_COMMIT", 22), ("KIND_TX_DML_COMMIT", 38)]:
        check(f"WAL kind {num} ({name})",
              re.search(rf"pub const {name}: u8 = {num};", record) is not None)

    ops_dir = os.path.join(src, "src/ops")
    ops = "\n".join(
        read(os.path.join(ops_dir, fn))
        for fn in sorted(os.listdir(ops_dir))
        if fn.endswith(".rs"))
    for v in ("1", "2", "3"):
        check(f"backup manifest v{v} accepted by reader",
              f'Some("{v}") => {v}' in ops)
    check("backup manifest written at v3",
          re.search(r"version: 3,", ops) is not None)

    raft_dir = os.path.join(src, "src/repl/raft")
    raft = "".join(read(os.path.join(raft_dir, fn))
                   for fn in sorted(os.listdir(raft_dir)) if fn.endswith(".rs"))
    check("raft write-batch env vars documented exist",
          "ESUYO_RAFT_WRITE_BATCH_MS" in raft and "ESUYO_RAFT_WRITE_BATCH_QUIET_MS" in raft
          and "ESUYO_RAFT_WRITE_BATCH" in raft)
    check("raft snapshot policy is 5000 logs",
          "SnapshotPolicy::LogsSinceLast(5000)" in raft)
    check("limited_get_log_entries bounds are 32 entries / 256 KiB",
          "MAX_BATCH_ENTRIES: usize = 32" in raft
          and "MAX_BATCH_BYTES: usize = 256 * 1024" in raft)
    check("snapshot install timeout default is 120 s (not 200 ms)",
          "unwrap_or(120_000)" in raft and "ESUYO_INSTALL_SNAPSHOT_TIMEOUT_MS" in raft)

    # EngineOptions (incl. its Default impl with the auto-vacuum
    # defaults) moved to src/sql/engine.rs in the #225 sql/mod.rs split.
    sqlmod = (read(os.path.join(src, "src/sql/mod.rs"))
              + read(os.path.join(src, "src/sql/engine.rs")))
    check("auto-vacuum waste floor default is 10 MiB",
          "10 * 1024 * 1024" in sqlmod and "ESUYO_VACUUM_MIN_BYTES" in sqlmod)

    server = read(os.path.join(src, "src/bin/esuyo-server.rs"))
    check("raft-peer exclusion refusal text exists",
          "--raft-peer list does not include this node's --raft-id" in server)


def wait_port(port, timeout=30):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return True
        except OSError:
            time.sleep(0.3)
    return False


class Server:
    def __init__(self, binary, data_dir, port, extra=()):
        self.cmd = [binary, "--data-dir", data_dir, "--listen", f"127.0.0.1:{port}",
                    "--auth", "trust", *extra]
        self.port = port
        self.proc = None
        self.log = data_dir + ".log"

    def start(self):
        self.proc = subprocess.Popen(
            self.cmd, stdout=open(self.log, "ab"), stderr=subprocess.STDOUT)
        if not wait_port(self.port):
            raise RuntimeError(f"server did not start; log: {read(self.log)[-2000:]}")

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)


def run_cli(binary, args, timeout=120):
    r = subprocess.run([binary, *args], capture_output=True, text=True, timeout=timeout)
    return r.returncode, (r.stdout + r.stderr).strip()


def behavioural_checks(binary, port):
    import psycopg

    work = tempfile.mkdtemp(prefix="doc-ops-check-")
    data = os.path.join(work, "data")
    mport = port + 1
    srv = Server(binary, data, port, ["--metrics-listen", f"127.0.0.1:{mport}"])
    try:
        srv.start()
        conn = psycopg.connect(
            f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo password=",
            autocommit=True)
        cur = conn.cursor()
        cur.execute("SELECT version()")
        check("version() string", cur.fetchone()[0] == "PostgreSQL 16.0 on esuyo-tsdb 0.1")
        cur.execute("SHOW esuyo_role")
        check("SHOW esuyo_role is standalone", cur.fetchone()[0] == "standalone")
        cur.execute("CREATE TABLE t (ts TIMESTAMP, tz TIMESTAMPTZ, tm TIME, d DATE, "
                    "sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        cur.execute("INSERT INTO t VALUES ('2026-12-11 09:30:00',"
                    "'2026-12-11 09:30:00+00','09:30:00','2026-12-11','AAPL',1.5),"
                    "('2026-12-11 09:31:00','2026-12-11 09:31:00+00','09:31:00',"
                    "'2026-12-11','MSFT',2.5)")
        cur.execute("SELECT sym, px FROM t ORDER BY ts")
        check("TIMESTAMPTZ/TIME/DATE columns insert+select",
              cur.fetchall() == [("AAPL", 1.5), ("MSFT", 2.5)])
        try:
            cur.execute("CREATE ROLE weakop LOGIN PASSWORD 'short'")
            check("short password refused 22023", False, "statement succeeded")
        except Exception as e:
            check("short password refused 22023 + exact text",
                  getattr(e, "sqlstate", None) == "22023"
                  and "passwords must be at least 12 characters long" in str(e)
                  and "at least one digit" in str(e) and "at least one symbol" in str(e),
                  str(e)[:160])
        cur.execute("SEAL TABLE t")
        conn.close()

        # metrics endpoints (server still running)
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{mport}/metrics", timeout=5) as r:
                body = r.read().decode()
            check("GET /metrics exposes esuyo_up", "esuyo_up 1" in body)
            with urllib.request.urlopen(f"http://127.0.0.1:{mport}/health", timeout=5) as r:
                check("GET /health answers 200", r.status == 200)
        except Exception as e:
            check("metrics endpoints", False, str(e))

        srv.stop()

        # offline backup round-trip
        bk = os.path.join(work, "bk")
        rc, out = run_cli(binary, ["admin", "backup", data, bk])
        check("offline admin backup succeeds", rc == 0, out.splitlines()[-1:] and out.splitlines()[-1] or out)
        manifest = os.path.join(bk, ".esuyo-backup-manifest")
        head = read(manifest).splitlines()[0] if os.path.exists(manifest) else ""
        check("backup manifest header is v3", head == "esuyo-backup\t3", head)
        rc, out = run_cli(binary, ["admin", "verify", bk])
        check("admin verify succeeds", rc == 0, out[:160])
        restored = os.path.join(work, "restored")
        rc, out = run_cli(binary, ["admin", "restore", bk, restored])
        check("admin restore succeeds", rc == 0, out[:160])

        # admin cluster converter on the (stopped) restored tree
        # (idempotent re-run on an already-clustered, sealed table)
        rc, out = run_cli(binary, ["admin", "cluster", restored, "--table", "t",
                                   "--column", "sym"])
        check("admin cluster converter succeeds", rc == 0, out[:200])
        parted = []
        for root, _dirs, files in os.walk(restored):
            parted += [f for f in files if f.endswith(".parted")]
        check("converter produced a .parted index", len(parted) >= 1, str(parted[:3]))

        # rows survive in the restored+converted tree
        srv2 = Server(binary, restored, port)
        srv2.start()
        try:
            c2 = psycopg.connect(
                f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo password=",
                autocommit=True)
            cur2 = c2.cursor()
            cur2.execute("SELECT sym, px FROM t ORDER BY ts")
            check("rows equal after backup/restore/convert",
                  cur2.fetchall() == [("AAPL", 1.5), ("MSFT", 2.5)])
            c2.close()
        finally:
            srv2.stop()

        # verify-data: clean tree rc0, flipped byte rc1 (last: the
        # flip intentionally corrupts this throwaway tree)
        rc, out = run_cli(binary, ["admin", "verify-data", restored])
        check("verify-data clean tree rc=0", rc == 0, out[:160])
        flipped = False
        for root, _dirs, files in os.walk(restored):
            for fn in files:
                if fn in ("px", "ts") and "2026.12.11" in root:
                    p = os.path.join(root, fn)
                    raw = bytearray(open(p, "rb").read())
                    if raw:
                        raw[0] ^= 0xFF
                        open(p, "wb").write(bytes(raw))
                        flipped = True
                        break
            if flipped:
                break
        if flipped:
            rc, out = run_cli(binary, ["admin", "verify-data", restored])
            check("verify-data catches flipped byte (rc=1, corrupt>=1)",
                  rc == 1 and "corrupt=" in out and "corrupt=0" not in out,
                  out[:200])
        else:
            check("verify-data byte-flip target found", False, "no px/ts column file")
    finally:
        try:
            srv.stop()
        except Exception:
            pass

    # Raft startup refusals (CLI only; no server ever binds)
    secret = os.path.join(work, "secret")
    open(secret, "w").write("s" * 32)
    os.chmod(secret, 0o600)
    raftdata = os.path.join(work, "raftdata")
    rc, out = run_cli(binary, [
        "--data-dir", raftdata, "--listen", f"127.0.0.1:{port}", "--auth", "trust",
        "--raft-id", "1", "--raft-listen", f"127.0.0.1:{port + 2}",
        "--raft-peer", f"2=127.0.0.1:{port}@127.0.0.1:{port + 2}",
        "--cluster-secret-file", os.path.join(work, "secret")], timeout=30)
    check("raft-peer list without own id refused",
          rc != 0 and "does not include this node's --raft-id 1" in out, out[:200])

    base = [binary, "--data-dir", raftdata, "--listen", f"127.0.0.1:{port}",
            "--auth", "trust", "--raft-id", "1",
            "--raft-listen", f"127.0.0.1:{port + 2}",
            "--raft-peer", f"1=127.0.0.1:{port}@127.0.0.1:{port + 2}",
            "--cluster-secret-file", secret]
    for label, extra in [("--wal-sync none under Raft", ["--wal-sync", "none"]),
                         ("--ack-mode replicas=1 under Raft", ["--ack-mode", "replicas=1"]),
                         ("--role under Raft", ["--role", "leader"])]:
        try:
            r = subprocess.run([*base, *extra], capture_output=True, text=True, timeout=20)
            out = (r.stdout + r.stderr).strip()
            check(f"{label} refused", r.returncode != 0, f"rc={r.returncode} {out[:160]}")
        except subprocess.TimeoutExpired:
            check(f"{label} refused", False, "process started and kept running")
    shutil.rmtree(work, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--server-bin", help="built esuyo-server binary")
    ap.add_argument("--src-dir", default=".")
    ap.add_argument("--port", type=int, default=24260)
    args = ap.parse_args()

    static_checks(args.src_dir)
    if args.server_bin:
        behavioural_checks(args.server_bin, args.port)
    else:
        print("SKIP behavioural checks (no --server-bin)")
    print(f"{len(PASSES)} passed, {len(FAILURES)} failed")
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())

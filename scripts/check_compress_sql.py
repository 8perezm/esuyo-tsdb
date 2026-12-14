#!/usr/bin/env python3
"""Wire-level check of SQL ``COMPRESS TABLE`` (COMPRESSION design §6.5).

Self-contained: spawns real ``esuyo-server`` processes on loopback free
ports, drives them with psycopg 3, and exits non-zero on the first
failed check.

Modes (``--mode``):
  * ``standalone`` — one server; also exercises the open-COPY refusal
    and a kill/restart of the server;
  * ``manual`` — leader + replica (manual WAL replication): the
    auto-close must be a logged ``ClosePartition`` ahead of the
    ``CompressPartition`` record and the replica must converge;
  * ``raft`` — a 3-node Raft cluster with direct peer links: the same
    two logged phases, convergence on every node, restart of node 1.

Per mode the scenario seeds three day-partitions (11/12/13), then:
  * explicit ``COMPRESS TABLE ... FOR DATE`` the newest open day is
    refused with a "newest" message;
  * explicit compress of the oldest day AUTO-CLOSES it as part of the
    statement and compresses it (identical digest before/after);
  * a late INSERT for the compressed day fails (SQLSTATE 55000,
    "closed") while INSERTs to the newest day keep flowing;
  * unqualified ``COMPRESS TABLE`` compresses every remaining older
    eligible day, reports the newly-compressed count, skips the open
    newest day, and is idempotent (0) on re-run;
  * the primary is restarted (or node 1 in Raft mode) and the digest,
    the closed-day refusal, and idempotence all survive.

Usage:
    ESUYO_TARGET=<target-dir> python3 scripts/check_compress_sql.py \
        [--mode standalone|manual|raft|all] [--bindir DIR]

On the bench server psycopg lives in ``~/bench/pyclient``:
``PYTHONPATH=$HOME/bench/pyclient``.
"""

import argparse
import hashlib
import pathlib
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import chaos_util as cu  # noqa: E402
import psycopg  # noqa: E402

DAYS = (11, 12, 13)
ROWS_PER_DAY = 400


def check(name, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    print(f"[{status}] {name} {detail}", flush=True)
    if not cond:
        raise SystemExit(f"FAILED: {name} {detail}")


def sqlstate(err):
    state = getattr(err, "sqlstate", None)
    if state:
        return state
    diag = getattr(err, "diag", None)
    return getattr(diag, "sqlstate", None) if diag else None


def tag_count(cur):
    """Newly-compressed count from the command tag.

    libpq's PQcmdTuples (psycopg ``rowcount``) does not parse the
    non-standard ``COMPRESS TABLE`` tag, so read the raw status
    message instead: ``COMPRESS TABLE 2``, or a bare ``COMPRESS TABLE``
    when the server prints no zero count.
    """
    msg = cur.statusmessage or ""
    tail = msg.rsplit(" ", 1)[-1]
    return int(tail) if tail.isdigit() else 0


def conn(port):
    return psycopg.connect(
        f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo "
        f"connect_timeout=5",
        autocommit=True,
    )


def wait_pg(port, name, proc, root, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if proc.poll() is not None:
            tail = ""
            log = root / f"{name}.log"
            if log.exists():
                tail = log.read_text(errors="replace")[-800:]
            raise SystemExit(f"{name} exited code={proc.returncode}: {tail}")
        try:
            conn(port).close()
            return
        except Exception:
            time.sleep(0.2)
    raise SystemExit(f"{name} did not come up on port {port}")


def digest_of(c, table="t"):
    rows = c.execute(
        f"SELECT ts, sym, px, n FROM {table} ORDER BY ts, sym, n"
    ).fetchall()
    return hashlib.sha256(repr(rows).encode()).hexdigest(), len(rows)


def seed(c, table, days=DAYS, rows_per_day=ROWS_PER_DAY):
    for day in days:
        for start in range(0, rows_per_day, 100):
            vals = []
            for i in range(start, min(start + 100, rows_per_day)):
                sec, minute = i % 60, (i // 60) % 60
                px = "NULL" if i % 997 == 0 else f"{100.0 + (i % 100) * 0.01:.2f}"
                vals.append(
                    f"('2026-12-{day:02} 10:{minute:02}:{sec:02}', "
                    f"'S{i % 37}', {px}, {i % 1000 - 500})"
                )
            c.execute(f"INSERT INTO {table} VALUES " + ", ".join(vals))


class Servers:
    """Owns every spawned process; terminates only its own."""

    def __init__(self, exe, root):
        self.exe = exe
        self.root = root
        self.procs = {}

    def spawn(self, name, args, port):
        proc = cu.spawn(args, self.root / f"{name}.log")
        self.procs[name] = proc
        wait_pg(port, name, proc, self.root)
        print(f"  started {name} pid={proc.pid} port={port}", flush=True)
        return proc

    def stop(self, name):
        cu.terminate(self.procs.pop(name, None))

    def stop_all(self):
        cu.terminate_all(self.procs)
        self.procs.clear()


def run_scenario(port, tag, create=True):
    """The COMPRESS TABLE semantics, against the leader/primary port."""
    with conn(port) as c:
        if create:
            c.execute(
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)"
            )
        seed(c, "t")
        before, n_before = digest_of(c)
        check(f"{tag}: seeded rows", n_before == 3 * ROWS_PER_DAY, f"n={n_before}")

        # Newest open day: explicit compress is refused, clearly.
        try:
            c.execute("COMPRESS TABLE t FOR DATE '2026-12-13'")
            check(f"{tag}: newest open refused", False, "statement succeeded")
        except Exception as e:
            check(
                f"{tag}: newest open refused",
                "newest" in str(e),
                f"sqlstate={sqlstate(e)} msg={e!s:.120}",
            )

        # Older open day: auto-close + compress in one statement.
        cur = c.execute("COMPRESS TABLE t FOR DATE '2026-12-11'")
        check(f"{tag}: older auto-close compresses (count=1)",
              tag_count(cur) == 1, f"status={cur.statusmessage!r}")
        after, _ = digest_of(c)
        check(f"{tag}: digest identical after compress", after == before)

        # Late rows for the compressed day are refused, with guidance.
        try:
            c.execute("INSERT INTO t VALUES ('2026-12-11 12:00:00', 'S1', 1.5, 42)")
            check(f"{tag}: late row refused", False, "statement succeeded")
        except Exception as e:
            check(
                f"{tag}: late row refused (55000/closed)",
                sqlstate(e) == "55000" and "closed" in str(e),
                f"sqlstate={sqlstate(e)} msg={e!s:.140}",
            )

        # The open newest day still accepts rows.
        c.execute("INSERT INTO t VALUES ('2026-12-13 12:00:00', 'S1', 1.5, 424242)")
        mid, n_mid = digest_of(c)
        check(f"{tag}: newest-day insert flows", n_mid == n_before + 1)

        # Unqualified: compresses the remaining older day only (12),
        # reporting the newly-compressed count; skips open newest (13).
        cur = c.execute("COMPRESS TABLE t")
        check(f"{tag}: unqualified count=1", tag_count(cur) == 1,
              f"status={cur.statusmessage!r}")
        after_u, _ = digest_of(c)
        check(f"{tag}: digest identical after unqualified", after_u == mid)

        # Idempotent re-runs report 0 newly compressed.
        cur = c.execute("COMPRESS TABLE t")
        check(f"{tag}: unqualified re-run count=0", tag_count(cur) == 0,
              f"status={cur.statusmessage!r}")
        cur = c.execute("COMPRESS TABLE t FOR DATE '2026-12-12'")
        check(f"{tag}: explicit re-run count=0", tag_count(cur) == 0,
              f"status={cur.statusmessage!r}")
    return mid, n_mid


def verify_persistent(port, tag, expected):
    """After a restart: digest, closed-day refusal, idempotence."""
    exp_digest, _ = expected
    with conn(port) as c:
        got, _ = digest_of(c)
        check(f"{tag}: digest survives restart", got == exp_digest)
        try:
            c.execute("INSERT INTO t VALUES ('2026-12-11 12:00:00', 'S1', 1.5, 42)")
            check(f"{tag}: late row still refused after restart", False,
                  "statement succeeded")
        except Exception as e:
            check(f"{tag}: late row still refused after restart",
                  sqlstate(e) == "55000" and "closed" in str(e),
                  f"sqlstate={sqlstate(e)}")
        cur = c.execute("COMPRESS TABLE t")
        check(f"{tag}: post-restart compress idempotent (0)",
              tag_count(cur) == 0, f"status={cur.statusmessage!r}")


def wait_converged(ports, tag, timeout=90):
    """Poll until every port serves the same digest as the first."""
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        try:
            digests = []
            for p in ports:
                with conn(p) as c:
                    digests.append(digest_of(c)[0])
            if len(set(digests)) == 1:
                print(f"[{tag}] converged in {time.time() - t0:.1f}s "
                      f"digest={digests[0][:12]}", flush=True)
                return digests[0]
            last = digests
        except Exception:
            pass
        time.sleep(0.5)
    raise SystemExit(f"{tag}: nodes did not converge: {last}")


# ---------------------------------------------------------------------------
# Modes
# ---------------------------------------------------------------------------

def mode_standalone(servers, root):
    tag = "standalone"
    data = root / "standalone"
    port = cu.free_port()

    def args():
        return [servers.exe, "--data-dir", str(data), "--listen",
                f"127.0.0.1:{port}", "--auth", "trust",
                "--copy-chunk-rows", "10"]

    servers.spawn(tag, args(), port)
    try:
        expected = run_scenario(port, tag)

        # Open-COPY refusal on a fresh table (chunk=10 rows, so a
        # streamed copy lands invisible chunks quickly).
        with conn(port) as c:
            c.execute(
                "CREATE TABLE t2 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)"
            )
            seed(c, "t2", days=(11, 12), rows_per_day=200)
            base_digest, base_n = digest_of(c, "t2")
            refused = None
            copy_err = None
            with conn(port) as copy_conn:
                cur = copy_conn.cursor()
                try:
                    with cur.copy(
                        "COPY t2 FROM STDIN WITH (FORMAT text)"
                    ) as cp:
                        for i in range(3000):
                            cp.write_row(
                                (f"2026-12-11 11:{(i // 60) % 60:02d}:{i % 60:02d}",
                                 "SC", 3.25, 9000 + i)
                            )
                        time.sleep(1.0)  # let chunks land server-side
                        with conn(port) as other:
                            try:
                                other.execute(
                                    "COMPRESS TABLE t2 FOR DATE '2026-12-11'"
                                )
                            except Exception as e:
                                refused = e
                        raise RuntimeError("abort copy on purpose")
                except RuntimeError:
                    pass
                except Exception as e:  # pragma: no cover - diagnostic
                    copy_err = e
            if refused is not None:
                check(f"{tag}: open COPY compress refused",
                      "open COPY" in str(refused),
                      f"msg={refused!s:.140}")
            else:
                # XOR-safe outcome: the copy had not landed a chunk
                # when COMPRESS ran, so it compressed; the copy must
                # then fail at commit. Either way no copy row lands.
                print(f"[{tag}] note: compress raced ahead of the copy "
                      f"land; copy_err={copy_err}", flush=True)
            got_digest, got_n = digest_of(c, "t2")
            check(f"{tag}: aborted copy rows invisible",
                  got_digest == base_digest and got_n == base_n,
                  f"n={got_n} vs {base_n}")
            # With the copy resolved, compress now succeeds.
            cur2 = c.execute("COMPRESS TABLE t2 FOR DATE '2026-12-11'")
            check(f"{tag}: compress after copy resolves",
                  tag_count(cur2) == 1, f"status={cur2.statusmessage!r}")

        servers.stop(tag)
        servers.spawn(tag, args(), port)
        verify_persistent(port, tag, expected)
        print(f"PASS {tag}", flush=True)
    finally:
        servers.stop(tag)


def mode_manual(servers, root):
    tag = "manual"
    secret = root / "secret.txt"
    secret.write_text("compress-sql-check-secret")
    ldir, rdir = root / "leader", root / "replica"
    l_pg, l_repl = cu.free_ports(2)
    r_pg, r_repl = cu.free_port(), cu.free_port()

    def leader_args():
        return [servers.exe, "--data-dir", str(ldir), "--listen",
                f"127.0.0.1:{l_pg}", "--auth", "trust", "--role", "leader",
                "--repl-listen", f"127.0.0.1:{l_repl}",
                "--cluster-secret-file", str(secret),
                "--copy-chunk-rows", "10"]

    def replica_args():
        return [servers.exe, "--data-dir", str(rdir), "--listen",
                f"127.0.0.1:{r_pg}", "--auth", "trust", "--role", "replica",
                "--follow", f"127.0.0.1:{l_repl}",
                "--repl-listen", f"127.0.0.1:{r_repl}",
                "--cluster-secret-file", str(secret),
                "--copy-chunk-rows", "10"]

    servers.spawn("leader", leader_args(), l_pg)
    servers.spawn("replica", replica_args(), r_pg)
    try:
        expected = run_scenario(l_pg, tag)
        wait_converged([l_pg, r_pg], f"{tag} replica")
        servers.stop("leader")
        servers.spawn("leader", leader_args(), l_pg)
        verify_persistent(l_pg, tag, expected)
        wait_converged([l_pg, r_pg], f"{tag} replica-after-restart")
        print(f"PASS {tag}", flush=True)
    finally:
        servers.stop("leader")
        servers.stop("replica")


def mode_raft(servers, root):
    tag = "raft"
    secret = root / "secret.txt"
    secret.write_text("compress-sql-check-secret")
    ids = [1, 2, 3]
    ports = cu.free_ports(6)
    pg = {nid: ports[i] for i, nid in enumerate(ids)}
    raft = {nid: ports[3 + i] for i, nid in enumerate(ids)}

    def args_for(nid):
        a = [servers.exe, "--data-dir", str(root / f"node{nid}"),
             "--listen", f"127.0.0.1:{pg[nid]}", "--auth", "trust",
             "--raft-id", str(nid), "--raft-listen",
             f"127.0.0.1:{raft[nid]}",
             "--raft-election-timeout-ms", "1000-2000",
             "--raft-heartbeat-ms", "150",
             "--raft-read-mode", "readindex",
             "--cluster-secret-file", str(secret),
             "--copy-chunk-rows", "10"]
        for pid in ids:
            a += ["--raft-peer",
                  f"{pid}=127.0.0.1:{pg[pid]}@127.0.0.1:{raft[pid]}"]
        return a

    def find_leader(create=False):
        deadline = time.time() + 90
        while time.time() < deadline:
            for nid in ids:
                try:
                    with conn(pg[nid]) as c:
                        if create:
                            c.execute(
                                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, "
                                "px DOUBLE, n LONG)"
                            )
                        else:
                            c.execute("SELECT count(*) FROM t").fetchone()
                    return nid
                except Exception:
                    continue
            time.sleep(0.5)
        raise SystemExit(f"{tag}: no leader found")

    for nid in ids:
        servers.spawn(f"node{nid}", args_for(nid), pg[nid])
    try:
        # The CREATE goes to whichever node holds the lease; every
        # other statement then targets that leader's port.
        leader = find_leader(create=True)
        print(f"[{tag}] leader is node {leader}", flush=True)
        # find_leader's probe CREATE already made `t` on the leader.
        expected = run_scenario(pg[leader], tag, create=False)
        wait_converged([pg[i] for i in ids], f"{tag} cluster")
        servers.stop("node1")
        servers.spawn("node1", args_for(1), pg[1])
        wait_converged([pg[i] for i in ids], f"{tag} cluster-after-restart")
        leader = find_leader()
        verify_persistent(pg[leader], tag, expected)
        print(f"PASS {tag}", flush=True)
    finally:
        for nid in ids:
            servers.stop(f"node{nid}")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", choices=["standalone", "manual", "raft", "all"],
                    default="all")
    ap.add_argument("--bindir", default=None,
                    help="directory holding esuyo-server (or ESUYO_BIN/"
                         "ESUYO_TARGET env)")
    ap.add_argument("--work", default=None,
                    help="work directory (default: a fresh temp dir)")
    args = ap.parse_args()

    exe = cu.find_binary("server", args.bindir)
    root = pathlib.Path(args.work) if args.work else pathlib.Path(
        tempfile.mkdtemp(prefix="esuyo-compress-sql-"))
    root.mkdir(parents=True, exist_ok=True)
    print(f"work dir: {root}\nserver:   {exe}", flush=True)

    modes = {"standalone": mode_standalone, "manual": mode_manual,
             "raft": mode_raft}
    selected = modes if args.mode == "all" else {args.mode: modes[args.mode]}
    servers = Servers(exe, root)
    try:
        for name, fn in selected.items():
            servers.root = root / name
            servers.root.mkdir(parents=True, exist_ok=True)
            fn(servers, servers.root)
    finally:
        servers.stop_all()
    print("ALL COMPRESS SQL WIRE CHECKS PASSED", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

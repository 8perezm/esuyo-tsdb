#!/usr/bin/env python3
"""Determine whether the PITR seq-176 'k empty' mismatch is a harness
checkpoint-granularity artifact (TRUNCATE and the following INSERT are two
WAL records, but the harness checkpoints only after both).

Prints the applied seq after each statement and restores at the TRUNCATE seq.
"""
import os, sys, shutil, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "review_backup"))
from rb import (  # noqa: E402
    ROOT, Server, CREATE_T, sql1, applied_seq, cli_restore, start_restored,
    wait_archive_settled,
)

base = os.path.join(ROOT, "rb3", "pitrseq")
shutil.rmtree(base, ignore_errors=True)
os.makedirs(base)
archive = os.path.join(base, "archive")
srv = Server("rb3-pitrseq", data_dir=os.path.join(base, "data"),
             extra=["--archive-wal", archive, "--wal-segment-bytes", "16384"]).start()
cur = srv.conn().cursor()
cur.execute(CREATE_T)
cur.execute("CREATE TABLE k (id LONG PRIMARY KEY, v LONG)")
cur.execute("INSERT INTO k VALUES (1, 10), (2, 20)")
bk = os.path.join(base, "base")
base_seq = sql1(cur, f"BACKUP TO '{bk}'")[0][1]
print("base_seq", base_seq)
cur.execute("INSERT INTO t (ts,sym,px,qty) VALUES ('2026-12-11 10:00:00','A',1.0,1)")
seq_before = applied_seq(cur)
cur.execute("TRUNCATE k")
seq_trunc = applied_seq(cur)
cur.execute("INSERT INTO k VALUES (9, 90)")
seq_after = applied_seq(cur)
print(f"seq_before={seq_before} seq_after_TRUNCATE={seq_trunc} seq_after_INSERT={seq_after}")
wait_archive_settled(os.path.join(base, "data", "wal"), archive, timeout=20)
srv.stop()
for label, until in [("before", seq_before), ("truncate", seq_trunc), ("after", seq_after)]:
    tgt = os.path.join(base, "rest-" + label)
    ok, out = cli_restore(bk, tgt, extra=["--until", str(until), "--wal-dir", archive])
    if not ok:
        print(label, "restore FAILED", out[:120]); continue
    rs = start_restored("rb3-pitrseq-" + label, tgt)
    got = sql1(rs.conn().cursor(), "SELECT id, v FROM k ORDER BY id")
    rs.stop()
    print(label, "until", until, "k=", got)

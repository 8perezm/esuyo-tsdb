#!/usr/bin/env python3
"""Shared helpers for the round-5 independent-review harness (laptop)."""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "review_backup4"))
sys.path.insert(0, os.path.join(HERE, "..", "review_backup"))
import rb4_util as U  # noqa: E402,F401
from rb4_util import rb, Server, make_server, start_raft, find_leader  # noqa: E402,F401
from rb4_util import (cli_restore, cli_verify, run_cli, sql1, report,  # noqa: E402,F401
                      dump_table, wait_count, wait_dump_equal, raft_status)
from rb import manifest_of, manifest_field, crc32c  # noqa: E402,F401

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup5-run")
os.makedirs(ROOT, exist_ok=True)
rb.ROOT = ROOT


def sql_backup(srv, dest, suffix="", timeout=180):
    """SQL BACKUP TO; returns (ok, rows_or_error_text)."""
    try:
        c = srv.conn()
        cur = c.cursor()
        rows = rb.sql1(cur, f"BACKUP TO '{dest}'{suffix}")
        c.close()
        return True, rows
    except Exception as e:
        return False, str(e)


def pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except Exception:
        return False

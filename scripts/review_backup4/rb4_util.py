"""Shared helpers for review-backup4 harness (runs on the laptop)."""
import os, sys, time, signal, shutil

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "review_backup"))
import rb  # noqa: E402
from rb import (Server, next_port, cli_restore, cli_verify, sql1,  # noqa: E402
                dump_table, wait_count, wait_dump_equal, raft_status,
                report, run_cli, manifest_of)

# Release harness-reserved raft-listen / aux ports when a Server stops.
_orig_stop = Server.stop


def _stop_with_extra(self, *a, **kw):
    for p in getattr(self, "_extra_ports", []) or []:
        try:
            rb.release_port(p)
        except Exception:
            pass
    self._extra_ports = []
    return _orig_stop(self, *a, **kw)


Server.stop = _stop_with_extra


def make_server(name, data_dir, extra, port, extra_ports=()):
    """Server bound to a pre-reserved pg port (peers reference it)."""
    s = Server(name, data_dir=data_dir, extra=extra)
    tmp = s.port
    s.port = port
    rb.release_port(tmp)
    s._extra_ports = list(extra_ports)
    s.start()
    return s


def start_raft(base, tag, ids, secret, restore_to_first=None, extra_extra=None,
               election_ms="400-800"):
    """Start a fresh Raft cluster of node ids. Restored dir (if given)
    is used for the first node; others start empty."""
    ports = {}
    for nid in ids:
        ports[nid] = (next_port(), next_port())
    peers = []
    for nid, (pg, rf) in ports.items():
        peers += ["--raft-peer", f"{nid}=127.0.0.1:{pg}@127.0.0.1:{rf}"]
    nodes = []
    for idx, nid in enumerate(ids):
        pg, rf = ports[nid]
        d = restore_to_first if (idx == 0 and restore_to_first) else os.path.join(base, f"{tag}-node{nid}")
        extra = ["--raft-id", str(nid), "--raft-listen", f"127.0.0.1:{rf}"] + peers + [
            "--cluster-secret-file", secret, "--raft-election-timeout-ms", election_ms,
            "--raft-heartbeat-ms", "150", "--raft-read-mode", "none", "--wal-sync", "always"]
        if extra_extra:
            extra += extra_extra
        s = make_server(f"{tag}-{nid}", d, extra, pg, extra_ports=[rf])
        nodes.append((nid, s))
    return nodes


def reserve_port(p):
    with rb.LOCK:
        rb._used_ports.add(p)


def restart_same_port(srv, sig=signal.SIGTERM):
    """Stop srv (optionally SIGKILL) then restart on the same pg port,
    same data dir and same flags (peers stay valid)."""
    old_port = srv.port
    extra_ports = list(getattr(srv, "_extra_ports", []) or [])
    srv.stop(sig=sig)
    for p in extra_ports:
        reserve_port(p)
    s2 = Server(srv.name, data_dir=srv.data, extra=list(srv.extra),
                user=srv.user, auth=srv.auth, cwd=srv.cwd, password=srv.password)
    tmp_port = s2.port
    s2.port = old_port
    rb.release_port(tmp_port)
    s2._extra_ports = extra_ports
    s2.start()
    return s2


def find_leader(nodes, timeout=30):
    return rb.wait_raft_leader(nodes, timeout=timeout)


def backup_sql(srv, dest, timeout=120):
    """SQL BACKUP TO from srv's pg port. Returns (ok, detail)."""
    try:
        c = srv.conn(); cur = c.cursor()
        rb.sql1(cur, f"BACKUP TO '{dest}'")
        c.close()
        return True, ""
    except Exception as e:
        return False, str(e)[:200]

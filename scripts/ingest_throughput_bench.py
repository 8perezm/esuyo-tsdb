#!/usr/bin/env python3
"""Bulk-ingest throughput over a real esuyo-server on loopback (stdlib only).

Measures rows/s for COPY FROM STDIN (text, CSV, binary) and multi-row
INSERT (1000 and 10000 rows per statement) against a standalone
`esuyo-server` process with a data directory on disk, at 1, 4 and 8
concurrent clients.  Payloads are built before the clock starts; the
clock covers every CopyData/Query frame through the final ReadyForQuery,
so wire time, decode, build, WAL, checksum and fsync are all included.

Usage (Linux test server):
  python3 ingest_throughput_bench.py \
      --server-bin ~/bench/wt-ingest-perf/target/release/esuyo-server \
      --data-dir  ~/bench/wt-ingest-perf/data/run \
      --rows 400000 --reps 3 --scenarios copy_text,copy_csv,copy_binary,insert_1000,insert_10000 \
      --clients 1,4,8

Prints a markdown table plus JSON lines (one per configuration).  Every
server started by this script is terminated before the script exits.
"""
import argparse
import datetime as dt
import json
import os
import shutil
import signal
import socket
import struct
import statistics
import subprocess
import sys
import threading
import time

SYMS = ("AAPL", "MSFT", "GOOG", "TSLA")
DAY = dt.datetime(2026, 12, 11, tzinfo=dt.timezone.utc)
PG_EPOCH = dt.datetime(2000, 1, 1, tzinfo=dt.timezone.utc)
BASE_US = int((DAY - PG_EPOCH).total_seconds() * 1_000_000)


def port_free():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def frame(tag, body=b""):
    return tag + struct.pack("!I", len(body) + 4) + body


def startup_packet(user="esuyo", database="esuyo"):
    body = struct.pack("!I", 196608)
    for k, v in (("user", user), ("database", database)):
        body += k.encode() + b"\x00" + v.encode() + b"\x00"
    body += b"\x00"
    return struct.pack("!I", len(body) + 4) + body


class ProtocolError(Exception):
    pass


class Conn:
    """Minimal synchronous PostgreSQL v3 client (trust auth only)."""

    def __init__(self, port, timeout=900):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock.settimeout(timeout)
        self.sock.sendall(startup_packet())
        self.messages = []
        self.ready()

    def _recv_exact(self, n):
        out = bytearray()
        while len(out) < n:
            chunk = self.sock.recv(min(1 << 20, n - len(out)))
            if not chunk:
                raise ProtocolError("server closed connection")
            out += chunk
        return bytes(out)

    def _read_messages_until_ready(self):
        """Consume framed messages up to and including ReadyForQuery.

        Returns the list of (tag, body) messages seen (excluding 'Z').
        """
        msgs = []
        while True:
            hdr = self._recv_exact(5)
            tag = hdr[:1]
            length = struct.unpack("!I", hdr[1:])[0]
            if length < 4:
                raise ProtocolError("bad message length %d" % length)
            body = self._recv_exact(length - 4) if length > 4 else b""
            if tag == b"Z":
                return msgs
            if tag == b"E":
                raise ProtocolError("server error: " + error_text(body))
            msgs.append((tag, body))

    def ready(self):
        self._read_messages_until_ready()

    def query(self, sql):
        self.sock.sendall(frame(b"Q", sql.encode() + b"\x00"))
        return self._read_messages_until_ready()

    def copy_in(self, sql, chunks, chunk_bytes=1 << 20):
        self.sock.sendall(frame(b"Q", sql.encode() + b"\x00"))
        # Read CopyInResponse (or an error/ReadyForQuery).
        while True:
            hdr = self._recv_exact(5)
            tag = hdr[:1]
            length = struct.unpack("!I", hdr[1:])[0]
            body = self._recv_exact(length - 4) if length > 4 else b""
            if tag == b"G":
                break
            if tag == b"E":
                raise ProtocolError("COPY setup error: " + error_text(body))
            if tag == b"Z":
                raise ProtocolError("COPY setup ended before CopyInResponse")
        # Send all CopyData frames, then CopyDone.
        for chunk in chunks:
            self.sock.sendall(frame(b"d", chunk))
        self.sock.sendall(frame(b"c"))
        return self._read_messages_until_ready()

    def query_value(self, sql):
        msgs = self.query(sql)
        for tag, body in msgs:
            if tag == b"D":
                n = struct.unpack("!H", body[:2])[0]
                off = 2
                vals = []
                for _ in range(n):
                    ln = struct.unpack("!i", body[off:off + 4])[0]
                    off += 4
                    if ln < 0:
                        vals.append(None)
                    else:
                        vals.append(body[off:off + ln].decode())
                        off += ln
                return vals[0] if vals else None
        return None

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


def error_text(body):
    parts = []
    i = 0
    while i < len(body) and body[i] != 0:
        code = chr(body[i])
        j = body.index(b"\x00", i)
        parts.append(code + "=" + body[i + 1:j].decode(errors="replace"))
        i = j + 1
    return ", ".join(parts)


def ts_text(i):
    # 1 ms spacing; 400k rows span ~400 s, comfortably inside one day.
    sec, ms = divmod(i, 1000)
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    return "2026-12-11 %02d:%02d:%02d.%03d000" % (h, m, s, ms)


def make_rows(start, count):
    rows = []
    for i in range(start, start + count):
        rows.append((ts_text(i), SYMS[i % 4], 100.0 + (i % 1000) * 0.01, i % 500))
    return rows


def text_payload(rows):
    return ("".join("%s\t%s\t%.2f\t%d\n" % r for r in rows)).encode()


def csv_payload(rows):
    return ("".join("%s,%s,%.2f,%d\n" % r for r in rows)).encode()


def binary_payload_indexed(start, count):
    """Binary payload built from integer indexes (no datetime parsing)."""
    out = bytearray()
    out += b"PGCOPY\n\xff\r\n\x00"
    out += struct.pack("!ii", 0, 0)
    for i in range(start, start + count):
        out += struct.pack("!h", 4)
        out += struct.pack("!i", 8)
        out += struct.pack("!q", BASE_US + i * 1000)
        b = SYMS[i % 4].encode()
        out += struct.pack("!i", len(b)) + b
        out += struct.pack("!i", 8) + struct.pack("!d", 100.0 + (i % 1000) * 0.01)
        out += struct.pack("!i", 8) + struct.pack("!q", i % 500)
    out += struct.pack("!h", -1)
    return bytes(out)


def chunks_of(data, size=1 << 20):
    return [data[i:i + size] for i in range(0, len(data), size)]


def insert_statements(table, total_rows, rows_per_stmt, start=0):
    stmts = []
    prefix = "INSERT INTO %s VALUES " % table
    for s in range(0, total_rows, rows_per_stmt):
        first = start + s
        n = min(rows_per_stmt, total_rows - s)
        rows = make_rows(first, n)
        values = ",".join("('%s','%s',%.2f,%d)" % r for r in rows)
        stmts.append((prefix + values).encode())
    return stmts


def start_server(args, port):
    cmd = [
        args.server_bin,
        "--data-dir", args.data_dir,
        "--listen", "127.0.0.1:%d" % port,
        "--auth", "trust",
        "--max-connections", "64",
        "--wal-sync", args.wal_sync,
    ]
    if args.copy_chunk_rows:
        cmd += ["--copy-chunk-rows", str(args.copy_chunk_rows)]
    env = os.environ.copy()
    env["PATH"] = os.path.expanduser("~/.local/bin:") + env.get("PATH", "")
    if args.copy_profile:
        env["ESUYO_COPY_PROFILE"] = "1"
    log = open(os.path.join(os.path.dirname(args.data_dir), "server.log"), "a")
    proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, env=env,
                            start_new_session=False)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("server exited early (%d); see %s" % (
                proc.returncode, log.name))
        try:
            c = socket.create_connection(("127.0.0.1", port), timeout=1)
            c.close()
            return proc, log
        except OSError:
            time.sleep(0.1)
    stop_server(proc, log)
    raise RuntimeError("server did not become ready")


def stop_server(proc, log):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    log.close()


def run_copy(client, port, table, fmt, payloads):
    if fmt == "text":
        sql = "COPY %s FROM STDIN" % table
    elif fmt == "csv":
        sql = "COPY %s FROM STDIN WITH (FORMAT csv)" % table
    else:
        sql = "COPY %s FROM STDIN WITH (FORMAT binary)" % table
    c = Conn(port)
    try:
        rows = payloads["rows"]
        t0 = time.perf_counter()
        c.copy_in(sql, payloads["chunks"])
        elapsed = time.perf_counter() - t0
        return rows, elapsed
    finally:
        c.close()


def run_insert(client, port, table, statements):
    c = Conn(port)
    try:
        rows = 0
        t0 = time.perf_counter()
        for stmt in statements:
            c.query(stmt.decode())
            rows += stmt.count(b"),(") + 1
        elapsed = time.perf_counter() - t0
        return rows, elapsed
    finally:
        c.close()


def run_config(control, port, cfg, rows, clients):
    name = cfg["name"]
    table = "it_%s_%d" % (name, clients)
    control.query("DROP TABLE IF EXISTS %s" % table)
    control.query("CREATE TABLE %s (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)" % table)

    work = []
    for c in range(clients):
        lo = rows * c // clients
        hi = rows * (c + 1) // clients
        mine = hi - lo
        if cfg["kind"] == "copy":
            if cfg["fmt"] == "binary":
                data = binary_payload_indexed(lo, mine)
            elif cfg["fmt"] == "csv":
                data = csv_payload(make_rows(lo, mine))
            else:
                data = text_payload(make_rows(lo, mine))
            work.append({"rows": mine, "chunks": chunks_of(data)})
        else:
            stmts = insert_statements(table, mine, cfg["rows_per_stmt"], start=lo)
            work.append(stmts)

    results = [None] * clients
    barrier = threading.Barrier(clients)

    def worker(idx):
        barrier.wait()
        if cfg["kind"] == "copy":
            results[idx] = run_copy(idx, port, table, cfg["fmt"], work[idx])
        else:
            results[idx] = run_insert(idx, port, table, work[idx])

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(clients)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if any(r is None for r in results):
        raise RuntimeError("a client thread failed")
    total_rows = sum(r[0] for r in results)
    wall = max(r[1] for r in results)
    got = control.query_value("SELECT count(*) FROM %s" % table)
    if got is None or int(got) != total_rows:
        raise RuntimeError("row count mismatch: expected %d, got %s" % (total_rows, got))
    return total_rows, wall, total_rows / wall


SCENARIOS = {
    "copy_text": {"kind": "copy", "fmt": "text", "name": "copy_text"},
    "copy_csv": {"kind": "copy", "fmt": "csv", "name": "copy_csv"},
    "copy_binary": {"kind": "copy", "fmt": "binary", "name": "copy_binary"},
    "insert_1000": {"kind": "insert", "rows_per_stmt": 1000, "name": "insert_1000"},
    "insert_10000": {"kind": "insert", "rows_per_stmt": 10000, "name": "insert_10000"},
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server-bin", required=True)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--rows", type=int, default=200000)
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--clients", default="1,4,8")
    ap.add_argument("--scenarios", default=",".join(SCENARIOS))
    ap.add_argument("--wal-sync", default="batch")
    ap.add_argument("--copy-chunk-rows", type=int, default=0)
    ap.add_argument("--copy-profile", action="store_true",
                    help="set ESUYO_COPY_PROFILE=1 on the server and log phase timers")
    ap.add_argument("--tag", default="run")
    args = ap.parse_args()

    clients = [int(x) for x in args.clients.split(",") if x.strip()]
    scenarios = [SCENARIOS[s] for s in args.scenarios.split(",") if s.strip()]
    port = port_free()
    os.makedirs(os.path.dirname(args.data_dir), exist_ok=True)
    if os.path.exists(args.data_dir):
        shutil.rmtree(args.data_dir)
    os.makedirs(args.data_dir)

    proc, log = start_server(args, port)
    print("# server pid=%d port=%d data=%s wal-sync=%s rows=%d tag=%s" % (
        proc.pid, port, args.data_dir, args.wal_sync, args.rows, args.tag))
    results = []
    try:
        control = Conn(port)
        try:
            for cfg in scenarios:
                for n in clients:
                    rates = []
                    for rep in range(args.reps):
                        rows, wall, rate = run_config(control, port, cfg, args.rows, n)
                        rates.append(rate)
                        print("# %s clients=%d rep=%d rows=%d wall=%.3fs rate=%.0f rows/s" % (
                            cfg["name"], n, rep + 1, rows, wall, rate), flush=True)
                    rec = {
                        "tag": args.tag, "scenario": cfg["name"], "clients": n,
                        "rows": args.rows, "reps": args.reps,
                        "min": round(min(rates)), "median": round(statistics.median(rates)),
                        "max": round(max(rates)), "rates": [round(r) for r in rates],
                    }
                    results.append(rec)
                    print("RESULT " + json.dumps(rec), flush=True)
        finally:
            control.close()
    finally:
        stop_server(proc, log)

    print("")
    print("| scenario | clients | rows/run | min rows/s | median rows/s |")
    print("|---|---:|---:|---:|---:|")
    for r in results:
        print("| %s | %d | %d | %d | %d |" % (
            r["scenario"], r["clients"], r["rows"], r["min"], r["median"]))


if __name__ == "__main__":
    main()

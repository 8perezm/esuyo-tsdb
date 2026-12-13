#!/usr/bin/env python3
"""Repeatable large-result delivery benchmark (stdlib only).

Loads a synthetic table (TIMESTAMP, SYMBOL, DOUBLE x3, LONG x2) into a
fresh/temporary data dir via raw-socket COPY, then times -- with a raw
socket client that does *not* decode rows -- how long a simple-query
text result and an extended-query binary result take to reach the last
byte (ReadyForQuery).

Usage (on the Linux test server):
  python3 delivery_bench.py --server-bin ~/bench/wt-encode/target/release/esuyo-server \
      --data-dir ~/bench/wt-encode/delivery-data --reps 5
  # second run reuses --data-dir (skips the COPY load if count matches)

Times are printed as JSON lines plus a median summary. No psycopg.
"""
import argparse
import json
import os
import socket
import struct
import subprocess
import sys
import time

READY = b"Z\x00\x00\x00\x05I"
NROWS_DEFAULT = 2_400_000
QUERY = "SELECT ts, sym, a, b, c, x, y FROM delivery_t"
QUERY5 = "SELECT ts, sym, a, b, c FROM delivery_t LIMIT 107364"

def find_free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p

def msg(t, body=b""):
    return t + struct.pack("!I", len(body) + 4) + body

def startup_packet(user="esuyo"):
    body = struct.pack("!I", 196608) + b"user\x00" + user.encode() + b"\x00database\x00esuyo\x00\x00"
    return struct.pack("!I", len(body) + 4) + body

def read_until_ready(sock):
    """Consume messages until ReadyForQuery (small control replies only)."""
    buf = b""
    while READY not in buf:
        chunk = sock.recv(1 << 16)
        if not chunk:
            raise RuntimeError("connection closed before ReadyForQuery")
        buf += chunk
    return buf

def read_exact_message_types(sock, want):
    """Read until a message of type `want` arrives (control path)."""
    buf = b""
    while True:
        chunk = sock.recv(1 << 16)
        if not chunk:
            raise RuntimeError(f"closed waiting for {want!r}")
        buf += chunk
        # scan framed messages
        i = 0
        while i + 5 <= len(buf):
            ln = struct.unpack("!I", buf[i+1:i+5])[0]
            if len(buf) < i + 1 + ln:
                break
            if buf[i:i+1] == want:
                return buf, i
            i += 1 + ln
        if len(buf) > (1 << 24):
            raise RuntimeError("control reply too large")

def connect(port):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 << 20)
    s.settimeout(600)
    s.connect(("127.0.0.1", port))
    s.sendall(startup_packet())
    read_until_ready(s)
    return s

def simple_query(sock, sql):
    sock.sendall(msg(b"Q", sql.encode() + b"\x00"))
    return read_until_ready(sock)

def gen_rows(n):
    syms = [f"S{i:04d}" for i in range(5000)]
    # second -> "2026-01-01 HH:MM:SS" (span = n ms < 1 day for n=2.4M)
    secs = []
    for sec in range((n + 999) // 1000 + 1):
        h = sec // 3600; m = (sec % 3600) // 60; ss = sec % 60
        secs.append(f"2026-01-01 {h:02d}:{m:02d}:{ss:02d}")
    out = []
    for i in range(n):
        sec, ms = divmod(i, 1000)
        a = ((i * 12345) % 100000) / 100.0 + 0.01
        b = ((i * 98765) % 1000000) / 1000.0 + 0.001
        c = ((i * 55555) % 10000000) / 10000.0 + 0.0001
        out.append(f"{secs[sec]}.{ms:03d}000\t{syms[i % 5000]}\t{a}\t{b}\t{c}\t{1000000+i}\t{(i*7) % 10000000}\n")
    return "".join(out)

def copy_load(sock, n):
    sock.sendall(msg(b"Q", b"COPY delivery_t FROM STDIN\x00"))
    buf = b""
    while b"G" not in buf[:1] and not buf:
        chunk = sock.recv(1 << 16)
        if not chunk:
            raise RuntimeError("closed during COPY setup")
        buf += chunk
        if b"G\x00" in buf:
            break
    data = gen_rows(n).encode()
    # send in ~1 MiB CopyData messages
    for off in range(0, len(data), 1 << 20):
        piece = data[off:off + (1 << 20)]
        sock.sendall(msg(b"d", piece))
    sock.sendall(msg(b"c"))
    resp = read_until_ready(sock)
    if b"COPY " not in resp:
        raise RuntimeError(f"COPY failed: {resp[:400]!r}")

def extended_binary_payload(sql):
    # Parse(statement="", sql, 0 param types)
    parse = msg(b"P", b"\x00" + sql.encode() + b"\x00" + struct.pack("!H", 0))
    # Bind(portal="", statement="", 0 param formats, 0 params, 1 result format = binary)
    bind_body = (b"\x00\x00" + struct.pack("!H", 0) + struct.pack("!H", 0)
                 + struct.pack("!H", 1) + struct.pack("!H", 1))
    bind = msg(b"B", bind_body)
    desc = msg(b"D", b"P\x00")
    exe = msg(b"E", b"\x00" + struct.pack("!I", 0))
    sync = msg(b"S")
    return parse + bind + desc + exe + sync

def time_query(sock, payload, expect_ready=True):
    """Send payload, recv (no decode) until ReadyForQuery. Returns dict."""
    t0 = time.perf_counter()
    sock.sendall(payload)
    total = 0
    t_first = None
    tail = b""
    while True:
        chunk = sock.recv(1 << 20)
        if not chunk:
            raise RuntimeError("connection closed mid-result")
        now = time.perf_counter()
        if t_first is None:
            t_first = now
        total += len(chunk)
        hay = tail + chunk
        idx = hay.find(READY)
        if idx >= 0:
            # ReadyForQuery must be the last 6 bytes of the stream. If
            # bytes follow it in this chunk it was a payload lookalike;
            # keep scanning after it (the real terminator still ends
            # the stream, and we stop when it is the chunk tail).
            if idx + len(READY) == len(hay):
                return {
                    "bytes": total,
                    "first_ms": (t_first - t0) * 1e3,
                    "total_ms": (now - t0) * 1e3,
                    "delivery_ms": (now - t_first) * 1e3,
                }
            tail = hay[idx + len(READY):]
            # A lookalike mid-chunk followed by the real terminator in a
            # later chunk: surrounding tail handling above keeps the
            # search correct because we only stop at exact chunk end,
            # and the server sends nothing after the real terminator.
            continue
        tail = hay[-5:]
    # unreachable

def peak_rss_kb(pid):
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1])
    except OSError:
        pass
    return None

def median(xs):
    xs = sorted(xs)
    m = len(xs) // 2
    return xs[m] if len(xs) % 2 else 0.5 * (xs[m-1] + xs[m])

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server-bin", required=True)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--rows", type=int, default=NROWS_DEFAULT)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--port", type=int, default=0)
    ap.add_argument("--small-only", action="store_true")
    args = ap.parse_args()

    os.makedirs(args.data_dir, exist_ok=True)
    port = args.port or find_free_port()
    env = dict(os.environ)
    proc = subprocess.Popen(
        [args.server_bin, "--data-dir", args.data_dir, "--listen", f"127.0.0.1:{port}",
         "--auth", "trust", "--user", "esuyo"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
    try:
        # wait for listen
        deadline = time.time() + 60
        while time.time() < deadline:
            try:
                s = socket.create_connection(("127.0.0.1", port), timeout=2)
                s.close()
                break
            except OSError:
                if proc.poll() is not None:
                    raise RuntimeError(f"server exited early {proc.returncode}")
                time.sleep(0.1)
        sock = connect(port)
        # setup if needed
        resp = simple_query(sock, "SELECT count(*) FROM delivery_t")
        # warm parse: resp contains the count as text; fresh dir errors
        if b"ErrorResponse" in resp or str(args.rows).encode() not in resp:
            # drop table if a stale partial exists, then create + load
            simple_query(sock, "DROP TABLE IF EXISTS delivery_t")
            simple_query(sock, "CREATE TABLE delivery_t (ts TIMESTAMP, sym SYMBOL, a DOUBLE, b DOUBLE, c DOUBLE, x LONG, y LONG)")
            t = time.perf_counter()
            copy_load(sock, args.rows)
            print(f"load_ms={(time.perf_counter()-t)*1e3:.1f} rows={args.rows}", flush=True)
            resp = simple_query(sock, "SELECT count(*) FROM delivery_t")
            if str(args.rows).encode() not in resp:
                raise RuntimeError(f"count mismatch after load: {resp[:200]!r}")
        else:
            print(f"reusing data dir rows={args.rows}", flush=True)

        runs = []
        if not args.small_only:
            modes = [("large_text", msg(b"Q", QUERY.encode() + b"\x00")),
                     ("large_binary", extended_binary_payload(QUERY))]
        else:
            modes = []
        modes += [("small_text", msg(b"Q", QUERY5.encode() + b"\x00")),
                  ("small_binary", extended_binary_payload(QUERY5))]
        # 1 warmup per mode (not recorded)
        for name, payload in modes:
            time_query(connect(port), payload)
        print("warmup done", flush=True)
        for rep in range(args.reps):
            for name, payload in modes:
                r = time_query(connect(port), payload)
                r.update({"mode": name, "rep": rep, "peak_rss_kb": peak_rss_kb(proc.pid)})
                runs.append(r)
                print(json.dumps(r), flush=True)
        for name, _ in modes:
            sub = [r for r in runs if r["mode"] == name]
            print(f"SUMMARY mode={name} reps={len(sub)} "
                  f"median_total_ms={median([r['total_ms'] for r in sub]):.1f} "
                  f"min_total_ms={min(r['total_ms'] for r in sub):.1f} "
                  f"median_first_ms={median([r['first_ms'] for r in sub]):.1f} "
                  f"median_delivery_ms={median([r['delivery_ms'] for r in sub]):.1f} "
                  f"bytes={sub[0]['bytes']} "
                  f"median_MBps={sub[0]['bytes']/median([r['total_ms'] for r in sub])/1e3:.1f} "
                  f"peak_rss_kb={peak_rss_kb(proc.pid)}", flush=True)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
    return 0

if __name__ == "__main__":
    sys.exit(main())

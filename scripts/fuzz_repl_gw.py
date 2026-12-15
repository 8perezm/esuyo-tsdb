#!/usr/bin/env python3
"""Hostile-input fuzz driver for the replication and gateway ports.

Loopback only. Starts its own leader (PG + replication ports) and a gateway
in front of it, throws random / truncated / oversized frames at the
replication port and random / malformed PostgreSQL frames at the gateway,
and verifies after every phase that both ports still serve a healthy session.

Usage (Linux benchmark box):
    python3 scripts/fuzz_repl_gw.py --iters 1500 --seed 1
"""

import argparse
import os
import random
import signal
import socket
import subprocess
import sys
import time

from fuzz_wire import Conn, frame, cstr, startup, random_payload, mutate, healthy


def wait_port(port, proc, timeout=10.0):
    end = time.time() + timeout
    while time.time() < end:
        if proc is not None and proc.poll() is not None:
            return False
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            s.close()
            return True
        except OSError:
            time.sleep(0.05)
    return False


def repl_frame(rng, payload, declared_len=None):
    """[len u32 LE][type u8][payload]."""
    n = len(payload) + 1 if declared_len is None else declared_len
    return (n & 0xFFFFFFFF).to_bytes(4, "little") + bytes([rng.randrange(256)]) + payload


def fuzz_repl(port, iters, rng, results):
    """Random plain frames / hostile lengths on the replication listener."""
    count = 0
    for _ in range(iters):
        # The replication listener holds sockets open while it waits for a
        # handshake, so use a short read timeout to keep the driver fast.
        c = Conn(port, timeout=0.15)
        mode = rng.randrange(6)
        if mode == 0:
            blob = random_payload(rng, rng.randrange(0, 256))
        elif mode == 1:
            blob = mutate(rng, repl_frame(rng, random_payload(rng, 64)))
        elif mode == 2:
            # Huge / zero declared frame lengths must be rejected, not allocated.
            n = rng.choice([0, 1, 2, 4, 65536, 65537, 1 << 20, 1 << 30, 0xFFFFFFFF])
            blob = n.to_bytes(4, "little") + random_payload(rng, rng.randrange(0, 64))
        elif mode == 3:
            # Truncated length header.
            blob = random_payload(rng, rng.randrange(0, 4))
        elif mode == 4:
            # A plausible HELLO with random payload (fails HMAC, no crash).
            import struct
            hello = struct.pack("<I", 2) + (123).to_bytes(8, "little")  # version=2, nonce
            hello += random_payload(rng, rng.randrange(0, 128))
            blob = repl_frame(rng, hello, declared_len=None)
            blob = blob[:4] + bytes([2]) + blob[5:]
        else:
            blob = random_payload(rng, rng.randrange(256, 65536))
        c.send(blob)
        c.drain(limit=1 << 18)
        c.close()
        count += 1
    results["repl"] = count


def fuzz_gateway(port, iters, rng, results):
    """Random / mutated frontend frames on the gateway listener."""
    seeds = [
        frame(b"Q", cstr("SELECT 1")),
        frame(b"Q", cstr("SELECT * FROM t")),
        frame(b"P", cstr("s") + cstr("SELECT $1::int") + b"\x00\x00"),
        frame(b"B", cstr("p") + cstr("s") + b"\x00\x00\x00\x00"),
        frame(b"D", b"S" + cstr("s")),
        frame(b"E", cstr("p") + (0).to_bytes(4, "big")),
        frame(b"S", b""),
        frame(b"X", b""),
    ]
    count = 0
    for _ in range(iters):
        c = Conn(port, timeout=0.3)
        if rng.randrange(3) == 0:
            # Pre-auth garbage.
            c.send(mutate(rng, startup()) if rng.randrange(2)
                   else random_payload(rng, rng.randrange(0, 256)))
        else:
            c.send(startup())
            c.drain(max_msgs=8)
            stream = bytearray()
            for _ in range(rng.randrange(1, 5)):
                m = rng.randrange(3)
                if m == 0:
                    stream += random_payload(rng, rng.randrange(0, 64))
                elif m == 1:
                    stream += mutate(rng, rng.choice(seeds))
                else:
                    stream += rng.choice(seeds)
            stream += frame(b"S", b"")
            c.send(bytes(stream))
        c.drain()
        c.close()
        count += 1
    results["gateway"] = count


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--iters", type=int, default=1000)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--pg-port", type=int, default=15600)
    ap.add_argument("--repl-port", type=int, default=15601)
    ap.add_argument("--gw-port", type=int, default=15602)
    ap.add_argument("--server-bin", default=os.path.expanduser(
        "~/bench/wt-hostile/target/debug/esuyo-server"))
    ap.add_argument("--gateway-bin", default=os.path.expanduser(
        "~/bench/wt-hostile/target/debug/esuyo-gateway"))
    args = ap.parse_args()

    rng = random.Random(args.seed)
    workdir = os.path.expanduser("~/bench/wt-hostile/fuzz-run")
    os.makedirs(workdir, exist_ok=True)
    secret = os.path.join(workdir, "secret-%d" % os.getpid())
    with open(secret, "wb") as f:
        f.write(b"fuzz-cluster-secret\n")

    procs = []
    try:
        server = subprocess.Popen([
            args.server_bin, "--data-dir", ":memory:",
            "--listen", "127.0.0.1:%d" % args.pg_port,
            "--repl-listen", "127.0.0.1:%d" % args.repl_port,
            "--role", "leader", "--auth", "trust",
            "--cluster-secret-file", secret,
            "--max-connections", "200",
        ], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        procs.append(server)
        if not wait_port(args.pg_port, server) or not wait_port(args.repl_port, server):
            print("FAIL: leader did not start:", server.stderr.read().decode(errors="replace")[-2000:])
            return 2

        gateway = subprocess.Popen([
            args.gateway_bin, "--listen", "127.0.0.1:%d" % args.gw_port,
            "--node", "127.0.0.1:%d@127.0.0.1:%d" % (args.pg_port, args.repl_port),
            "--auth", "trust", "--backend-auth", "trust",
            "--cluster-secret-file", secret,
            "--max-connections", "200",
        ], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        procs.append(gateway)
        if not wait_port(args.gw_port, gateway):
            print("FAIL: gateway did not start:", gateway.stderr.read().decode(errors="replace")[-2000:])
            return 2

        results = {}
        phases = [
            ("repl", lambda: fuzz_repl(args.repl_port, args.iters, rng, results), args.pg_port),
            ("gateway", lambda: fuzz_gateway(args.gw_port, args.iters, rng, results), args.gw_port),
        ]
        for name, fn, alive_port in phases:
            print("[fuzz] phase %s ..." % name, flush=True)
            fn()
            for p in procs:
                if p.poll() is not None:
                    print("FAIL: process died during phase %s" % name)
                    return 1
            if not healthy(alive_port):
                print("FAIL: server not healthy after phase %s" % name)
                return 1
            print("[fuzz] phase %s OK" % name, flush=True)
        print("RESULT: PASS", results)
        return 0
    finally:
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=5)
        try:
            os.unlink(secret)
        except OSError:
            pass


if __name__ == "__main__":
    sys.exit(main())

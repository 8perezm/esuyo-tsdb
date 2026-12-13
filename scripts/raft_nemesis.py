"""Asyncio TCP nemesis proxy for Raft chaos testing (Phase 6a).

One proxy listener per *directed* edge (src node -> dst node). Raft
nodes dial each other through these proxies via `--raft-proxy-peer`
overrides, so this process can, per directed edge:

  * cut     -- refuse new connections and drop in-flight ones,
  * delay   -- add a fixed latency to forwarded chunks,
  * throttle-- cap throughput (KiB/s) on forwarded chunks,
  * heal    -- restore the edge to a transparent pass-through.

The membership/advertised addresses are untouched: proxies only sit
on the dial path. This is pure user-space networking: no OS,
firewall, service, registry or power-setting changes.

Two ways to drive it:

  * Imported from scripts/raft_chaos.py: `Nemesis` runs the asyncio
    loop in a daemon thread and exposes synchronous control methods
    (cut/heal/delay/throttle/partition/heal_all).
  * Standalone: `python raft_nemesis.py --control-port 25999
    --edge 1->2=127.0.0.1:26433 ...` then send JSON lines to the
    control port, e.g. {"op":"cut","edge":"1->2"},
    {"op":"delay","edge":"1->2","ms":250},
    {"op":"throttle","edge":"1->2","kbps":50},
    {"op":"heal","edge":"1->2"}, {"op":"status"}.
    Proxy listen ports are printed as {"edge":..., "listen":"..."}
    JSON lines on stdout at startup (pass :0 for an ephemeral port).
"""
import argparse
import asyncio
import json
import sys
import threading


class Edge:
    """One directed proxy: listen_addr -> target_addr with faults."""

    def __init__(self, name, listen_host, listen_port, target_host, target_port):
        self.name = name
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.target_host = target_host
        self.target_port = target_port
        self.cut_flag = False
        self.delay_ms = 0
        self.throttle_kbps = 0  # 0 = unlimited
        self.server = None
        self.loop = None
        self.pairs = set()  # (client_writer, peer_writer)
        self.tasks = set()  # in-flight _handle tasks

    @property
    def listen_addr(self):
        if self.server is not None and self.server.sockets:
            return self.server.sockets[0].getsockname()
        return (self.listen_host, self.listen_port)

    # -- control (callable from any thread) ---------------------------

    def _close_pairs_soon(self):
        def close_all():
            for cw, pw in list(self.pairs):
                for w in (cw, pw):
                    try:
                        w.close()
                    except Exception:
                        pass
            self.pairs.clear()

        if self.loop is not None:
            self.loop.call_soon_threadsafe(close_all)
        else:
            close_all()

    def set_cut(self, on):
        self.cut_flag = bool(on)
        if self.cut_flag:
            self._close_pairs_soon()

    def set_delay(self, ms):
        self.delay_ms = max(0, int(ms))

    def set_throttle(self, kbps):
        self.throttle_kbps = max(0, int(kbps))

    def heal(self):
        self.cut_flag = False
        self.delay_ms = 0
        self.throttle_kbps = 0

    def status(self):
        return {
            "edge": self.name,
            "listen": f"{self.listen_addr[0]}:{self.listen_addr[1]}",
            "target": f"{self.target_host}:{self.target_port}",
            "cut": self.cut_flag,
            "delay_ms": self.delay_ms,
            "throttle_kbps": self.throttle_kbps,
            "pairs": len(self.pairs),
        }

    # -- proxy engine --------------------------------------------------

    async def start(self, loop):
        self.loop = loop
        self.server = await asyncio.start_server(
            self._handle, self.listen_host, self.listen_port
        )
        return self.listen_addr

    async def stop(self):
        self.set_cut(True)
        for t in list(self.tasks):
            t.cancel()
        if self.tasks:
            await asyncio.sleep(0.05)
        if self.server is not None:
            self.server.close()
            try:
                await self.server.wait_closed()
            except Exception:
                pass
            self.server = None

    async def _handle(self, reader, writer):
        task = asyncio.current_task()
        self.tasks.add(task)
        try:
            await self._handle_inner(reader, writer)
        finally:
            self.tasks.discard(task)

    async def _handle_inner(self, reader, writer):
        if self.cut_flag:
            writer.close()
            return
        try:
            peer_reader, peer_writer = await asyncio.open_connection(
                self.target_host, self.target_port
            )
        except Exception:
            writer.close()
            return
        pair = (writer, peer_writer)
        self.pairs.add(pair)
        up = asyncio.ensure_future(self._pump(reader, peer_writer))
        down = asyncio.ensure_future(self._pump(peer_reader, writer))
        try:
            await asyncio.wait({up, down}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            up.cancel()
            down.cancel()
            self.pairs.discard(pair)
            for w in (writer, peer_writer):
                try:
                    w.close()
                except Exception:
                    pass

    async def _pump(self, reader, writer):
        try:
            while True:
                if self.cut_flag:
                    return
                chunk = await reader.read(65536)
                if not chunk:
                    return
                if self.delay_ms > 0:
                    await asyncio.sleep(self.delay_ms / 1000.0)
                if self.cut_flag:
                    return
                if self.throttle_kbps > 0:
                    # Spread this chunk over its transmission time.
                    secs = len(chunk) / (self.throttle_kbps * 1024.0)
                    await asyncio.sleep(min(secs, 5.0))
                if self.cut_flag:
                    return
                writer.write(chunk)
                await writer.drain()
        except (ConnectionError, asyncio.CancelledError, OSError):
            return


class Nemesis:
    """Owns a set of directed edges; loop runs in a daemon thread."""

    def __init__(self):
        self.edges = {}  # "src->dst" -> Edge
        self.loop = None
        self._thread = None
        self._stopped = threading.Event()

    def add_edge(self, name, listen_host, listen_port, target_host, target_port):
        e = Edge(name, listen_host, listen_port, target_host, target_port)
        self.edges[name] = e
        return e

    def start(self):
        self.loop = asyncio.new_event_loop()

        async def boot():
            for e in self.edges.values():
                await e.start(self.loop)

        self.loop.run_until_complete(boot())
        self._thread = threading.Thread(
            target=self._run_loop, name="raft-nemesis", daemon=True
        )
        self._thread.start()
        return self

    def _run_loop(self):
        asyncio.set_event_loop(self.loop)
        try:
            self.loop.run_forever()
        finally:
            try:
                self.loop.close()
            except Exception:
                pass

    def stop(self):
        if self._thread is None:
            return
        self._stopped.set()

        async def shutdown():
            for e in self.edges.values():
                await e.stop()

        try:
            fut = asyncio.run_coroutine_threadsafe(shutdown(), self.loop)
            fut.result(timeout=5)
        except Exception:
            pass
        self.loop.call_soon_threadsafe(self.loop.stop)
        self._thread.join(timeout=5)
        self._thread = None

    # -- synchronous control ------------------------------------------

    def listen_addr(self, name):
        host, port = self.edges[name].listen_addr
        return f"{host}:{port}"

    def cut(self, name):
        self.edges[name].set_cut(True)

    def heal(self, name):
        self.edges[name].heal()

    def heal_all(self):
        for e in self.edges.values():
            e.heal()

    def set_delay(self, name, ms):
        self.edges[name].set_delay(ms)

    def set_throttle(self, name, kbps):
        self.edges[name].set_throttle(kbps)

    def partition(self, node, all_ids):
        """Cut every directed edge to/from `node` (both directions)."""
        for other in all_ids:
            if other == node:
                continue
            for name in (f"{node}->{other}", f"{other}->{node}"):
                if name in self.edges:
                    self.edges[name].set_cut(True)

    def status(self):
        return [e.status() for e in self.edges.values()]


# ---------------------------------------------------------------------
# Standalone mode: proxies + JSON-lines control socket.
# ---------------------------------------------------------------------


async def _control_server(nem, host, port, out):
    async def handle(reader, writer):
        try:
            while True:
                line = await reader.readline()
                if not line:
                    return
                try:
                    req = json.loads(line.decode("utf-8", "replace"))
                    op = req.get("op")
                    if op == "status":
                        resp = {"status": nem.status()}
                    elif op in ("cut", "heal", "delay", "throttle"):
                        name = req["edge"]
                        if op == "cut":
                            nem.cut(name)
                        elif op == "heal":
                            nem.heal(name)
                        elif op == "delay":
                            nem.set_delay(name, req.get("ms", 0))
                        else:
                            nem.set_throttle(name, req.get("kbps", 0))
                        resp = {"ok": True, "edge": nem.edges[name].status()}
                    elif op == "quit":
                        resp = {"ok": True}
                        writer.write((json.dumps(resp) + "\n").encode())
                        await writer.drain()
                        writer.close()
                        asyncio.get_running_loop().stop()
                        return
                    else:
                        resp = {"error": f"unknown op {op!r}"}
                except Exception as exc:  # never crash the control loop
                    resp = {"error": str(exc)}
                writer.write((json.dumps(resp) + "\n").encode())
                await writer.drain()
        except (ConnectionError, OSError):
            return

    return await asyncio.start_server(handle, host, port)


def _parse_edge(spec):
    # "1->2=127.0.0.1:0@127.0.0.1:26433" or "1->2=127.0.0.1:26433"
    name, _, addr = spec.partition("=")
    if "@" in addr:
        listen, _, target = addr.partition("@")
    else:
        listen, target = "127.0.0.1:0", addr
    lh, _, lp = listen.rpartition(":")
    th, _, tp = target.rpartition(":")
    return name, lh or "127.0.0.1", int(lp or 0), th, int(tp)


async def _standalone(args):
    nem = Nemesis()
    for spec in args.edge:
        name, lh, lp, th, tp = _parse_edge(spec)
        nem.add_edge(name, lh, lp, th, tp)
    loop = asyncio.get_running_loop()
    nem.loop = loop
    for e in nem.edges.values():
        await e.start(loop)
        print(json.dumps({"edge": e.name, "listen": nem.listen_addr(e.name)}), flush=True)
    ctrl = await _control_server(nem, "127.0.0.1", args.control_port, None)
    print(
        json.dumps({"control": f"127.0.0.1:{args.control_port}"}),
        flush=True,
    )
    try:
        await ctrl.serve_forever()
    finally:
        for e in nem.edges.values():
            await e.stop()
        ctrl.close()


def main(argv=None):
    ap = argparse.ArgumentParser(description="Raft nemesis TCP proxy")
    ap.add_argument("--control-port", type=int, default=25999)
    ap.add_argument(
        "--edge",
        action="append",
        required=True,
        help="src->dst=[listen_host:port@]target_host:port (repeatable)",
    )
    args = ap.parse_args(argv)
    try:
        asyncio.run(_standalone(args))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())

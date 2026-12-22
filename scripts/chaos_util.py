"""Shared helpers for the chaos harnesses (Linux-first, portable).

Nothing in this module imports psycopg, so it can be unit-tested without a
running server.  It centralises three things the harnesses kept getting
wrong:

  * resolving the server/gateway binaries without hard-coded ``.exe`` names;
  * allocating free loopback ports and killing *only* processes this module
    started (never by name, never via ``taskkill``);
  * the invariant predicates, so a fault-injection self-test can prove each
    one really fires (the harnesses must not pass vacuously).

``self_test()`` injects the four faults the harnesses guard against (lost
acked row, extra row, diverged follower, torn data file) plus the
``#table``/``#version`` schema-header regression and checks that every
injected fault is rejected.  It returns 0 iff every detector fired.
"""
import hashlib
import os
import pathlib
import shutil
import signal
import socket
import subprocess
import tempfile
import time

_ALLOCATED_PORTS = set()

WIDTHS = {"bool": 1, "long": 8, "float": 8, "double": 8, "symbol": 4,
          "timestamp": 8, "numeric": 8}
TYPE_ALIASES = {"bigint": "long", "int": "long", "integer": "long",
                "double": "float", "real": "float", "varchar": "symbol",
                "text": "symbol"}


class Violation(Exception):
    """Raised by require() for an invariant breach (never stripped by -O)."""


def require(cond, msg):
    if not cond:
        raise Violation(msg)
    return cond


class Violations:
    """Collect invariant failures without stopping the run."""

    def __init__(self):
        self.items = []

    def fail(self, msg):
        self.items.append(msg)
        return False

    def check(self, cond, msg):
        if not cond:
            return self.fail(msg)
        return True

    def extend(self, msgs):
        for m in msgs:
            self.fail(m)

    def __len__(self):
        return len(self.items)

    def __bool__(self):
        return bool(self.items)

    def report(self, title="VIOLATIONS", limit=20):
        print(f"{title}: {len(self.items)}", flush=True)
        for m in self.items[:limit]:
            print(f"  - {m}", flush=True)


# ---------------------------------------------------------------------------
# Binaries
# ---------------------------------------------------------------------------

def find_binary(kind, override=None):
    """Return a path to an existing ``esuyo-server`` / ``esuyo-gateway``.

    ``override`` may be a directory or a full path.  ``ESUYO_BIN`` and
    ``ESUYO_TARGET`` (``<target>/release``) are honoured.  On Linux the
    extensionless name is canonical; a legacy ``.exe`` name is accepted as a
    fallback so the same script still works on Windows.  No hard-coded
    user-home path is used.
    """
    name = "esuyo-server" if kind == "server" else "esuyo-gateway"
    names = [name, name + ".exe"]
    candidates = []

    def add(p):
        if p:
            candidates.append(pathlib.Path(p))

    if override:
        p = pathlib.Path(override)
        if p.is_dir():
            for n in names:
                add(p / n)
        else:
            add(p)
    env_bin = os.environ.get("ESUYO_BIN")
    if env_bin:
        p = pathlib.Path(env_bin)
        if p.is_dir():
            for n in names:
                add(p / n)
        else:
            add(p)
    for root in (os.environ.get("ESUYO_TARGET"),
                 str(pathlib.Path.home() / ".cargo" / "target")):
        if root:
            for n in names:
                add(pathlib.Path(root) / "release" / n)
    for n in names:
        found = shutil.which(n)
        if found:
            add(found)

    seen = set()
    for c in candidates:
        key = str(c)
        if key in seen:
            continue
        seen.add(key)
        if c.is_file():
            return key
    raise SystemExit(
        f"cannot find {name}; set ESUYO_BIN or ESUYO_TARGET "
        f"(tried: {', '.join(str(c) for c in candidates)})"
    )


# ---------------------------------------------------------------------------
# Ports and processes (only ever touch processes we started ourselves)
# ---------------------------------------------------------------------------

def free_port():
    """Pick a currently-free loopback port, never returning one twice."""
    for _ in range(1000):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        finally:
            s.close()
        if port not in _ALLOCATED_PORTS:
            _ALLOCATED_PORTS.add(port)
            return port
    raise RuntimeError("could not find a free loopback port")


def free_ports(n):
    """Pick ``n`` free loopback ports, holding every socket bound until
    the whole set is chosen.

    Binding port 0 lets the OS pick, and keeping all sockets open until
    the batch is complete means no other process on this shared host can
    be handed one of these ports in between individual picks (the window
    free_port-then-close repeated per port would leave open).  Ports are
    released again just before the batch is returned, so a residual race
    remains in the gap between returning and the servers binding: on a
    shared host another process can take one of these ports in that gap.
    Startup code must tolerate that (see ``start_cluster_with_respawn``:
    re-running only the allocation + spawn of the whole startup with a
    fresh batch when a process dies with a bind conflict), rather than
    pretending the batch itself closes the race.
    """
    ports = []
    socks = []
    try:
        for _ in range(n):
            for _try in range(1000):
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                try:
                    s.bind(("127.0.0.1", 0))
                    port = s.getsockname()[1]
                except Exception:
                    s.close()
                    continue
                if port in _ALLOCATED_PORTS or port in ports:
                    s.close()
                    continue
                break
            else:
                raise RuntimeError("could not find a free loopback port")
            socks.append(s)
            ports.append(port)
    finally:
        for s in socks:
            s.close()
    _ALLOCATED_PORTS.update(ports)
    return ports


def release_port(port):
    _ALLOCATED_PORTS.discard(port)


# ---------------------------------------------------------------------------
# Readiness waiting: generous bounded polls, fail fast on a dead process,
# and always leave a diagnosable trail (work dir + node log tails).
# ---------------------------------------------------------------------------

READY_BASE_S = 120.0
READY_CAP_S = 180.0


def load1():
    """1-minute load average, or None when it cannot be read."""
    try:
        return float(os.getloadavg()[0])
    except Exception:
        pass
    try:
        text = pathlib.Path("/proc/loadavg").read_text().split()
        return float(text[0])
    except Exception:
        return None


def scaled_timeout(base_s, cap_s, load=None):
    """``base_s`` at idle, growing towards ``cap_s`` as load rises.

    A node under startup heal on a host at load 8-19 needs far longer
    than the same node on a quiet host; a fixed short deadline turns
    that slowness into a spurious "did not come up" failure.  Pure
    function of ``load`` (None means: read it now, else ``base_s``).
    """
    if load is None:
        load = load1()
    if load is None:
        return float(base_s)
    factor = 1.0 + max(0.0, float(load) - 2.0) / 8.0
    return min(float(cap_s), max(float(base_s), base_s * factor))


def _env_timeout(name):
    raw = os.environ.get(name)
    if not raw:
        return None
    try:
        value = float(raw)
    except ValueError:
        return None
    return min(600.0, max(1.0, value))


def ready_timeout():
    return _env_timeout("ESUYO_CHAOS_READY_TIMEOUT_S") or scaled_timeout(
        READY_BASE_S, READY_CAP_S)


def create_timeout():
    return _env_timeout("ESUYO_CHAOS_CREATE_TIMEOUT_S") or scaled_timeout(
        120.0, READY_CAP_S)


def log_tail(path, max_lines=40, max_bytes=8000):
    """Last lines of a log file ('' when unreadable); never raises."""
    try:
        data = pathlib.Path(path).read_bytes()
    except Exception:
        return ""
    if len(data) > max_bytes:
        data = data[-max_bytes:]
    lines = data.decode("utf-8", errors="replace").splitlines()
    return "\n".join(lines[-max_lines:])


def failure_context(workdir, log_paths=()):
    """Text identifying the work dir and tailing every node log."""
    parts = [f"work dir: {workdir}"]
    for p in log_paths:
        parts.append(f"--- tail of {p} ---")
        parts.append(log_tail(p) or "(empty or unreadable)")
    return "\n".join(parts)


def print_failure_context(workdir, log_paths=()):
    text = failure_context(workdir, log_paths)
    print(text, flush=True)
    return text


def _dead(proc):
    return proc is not None and proc.poll() is not None


def _fail_fast(msg, workdir, log_paths, print_context=True):
    if print_context:
        print_failure_context(workdir, log_paths)
    err = SystemExit(msg)
    if print_context:
        err._chaos_context_printed = True
    raise err


def wait_ready(name, port, proc, try_once, workdir=None, log_paths=(),
               timeout_s=None, poll_s=0.5, print_context=True):
    """Poll ``try_once()`` until it succeeds, the process dies, or the
    (load-scaled, bounded) timeout expires.

    ``try_once`` must do the real readiness probe (connect to the SQL
    port and run a trivial query); a bare TCP connect is not enough,
    because a node can accept sockets while its startup heal is still
    running.  A dead process fails fast with the log tails; a live but
    still-starting process is waited for.  Raises SystemExit on either
    failure, with the work dir and log tails printed.
    """
    timeout_s = ready_timeout() if timeout_s is None else float(timeout_s)
    deadline = time.monotonic() + timeout_s
    attempts = 0
    last = None
    while True:
        attempts += 1
        if _dead(proc):
            _fail_fast(
                f"{name} (pid {proc.pid}) exited code={proc.returncode} "
                f"before becoming ready on port {port}",
                workdir, log_paths, print_context=print_context)
        try:
            try_once()
            if attempts > 1:
                print(f"  {name} ready on port {port} after "
                      f"{attempts} attempt(s)", flush=True)
            return attempts
        except Exception as e:  # still starting: keep waiting
            last = e
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            _fail_fast(
                f"{name} did not become ready on port {port} within "
                f"{timeout_s:.0f}s (attempts={attempts}, "
                f"load1={load1()}, last error: {last!r})",
                workdir, log_paths, print_context=print_context)
        time.sleep(min(poll_s, remaining))


def retry_until(description, fn, workdir=None, log_paths=(), procs=(),
                timeout_s=None, initial_delay_s=0.5, max_delay_s=5.0):
    """Call ``fn()`` with growing backoff until it succeeds or the
    bounded timeout expires; print why each attempt is being retried.

    Used for the first CREATE TABLE through the gateway, which cannot
    succeed until the cluster has elected a leader.  If any watched
    process dies, fail fast with the log tails instead of burning the
    whole budget.  Returns fn's result; raises SystemExit on failure.
    """
    timeout_s = create_timeout() if timeout_s is None else float(timeout_s)
    deadline = time.monotonic() + timeout_s
    delay = float(initial_delay_s)
    attempts = 0
    last = None
    while True:
        attempts += 1
        for proc in procs:
            if _dead(proc):
                _fail_fast(
                    f"{description}: watched process pid {proc.pid} "
                    f"exited code={proc.returncode} during retry",
                    workdir, log_paths)
        try:
            return fn()
        except Exception as e:
            last = e
        remaining = deadline - time.monotonic()
        elapsed = timeout_s - remaining
        if remaining <= 0:
            _fail_fast(
                f"{description} never succeeded within {timeout_s:.0f}s "
                f"after {attempts} attempt(s); last error: {last!r}",
                workdir, log_paths)
        print(f"  {description}: attempt {attempts} failed after "
              f"{elapsed:.1f}s of {timeout_s:.0f}s budget: {last!r}; "
              f"retrying in {delay:.1f}s", flush=True)
        time.sleep(min(delay, remaining))
        delay = min(float(max_delay_s), delay * 1.5)


ADDR_IN_USE_MARKERS = ("address already in use", "os error 98")


def addr_in_use_in_log(path):
    """True if ``path`` (a node log) records a bind conflict."""
    try:
        text = pathlib.Path(path).read_text(errors="ignore")
    except OSError:
        return False
    low = text.lower()
    return any(m in low for m in ADDR_IN_USE_MARKERS)


def bind_conflict(procs_with_logs):
    """True iff some spawned proc is dead AND its log shows EADDRINUSE.

    ``procs_with_logs`` is an iterable of ``(proc, log_path)`` pairs, or a
    zero-arg callable returning one.  A live process whose log merely
    mentions the error, and a dead process that died for any other reason,
    are NOT bind conflicts: those stay fail-fast, never respawned.
    """
    pairs = procs_with_logs() if callable(procs_with_logs) else procs_with_logs
    for proc, logpath in pairs:
        if proc is not None and _dead(proc) and addr_in_use_in_log(logpath):
            return True
    return False


def wipe_raft_meta_files(root):
    """Unlink the per-node raft meta files a server persists NEXT TO its
    data dir (``<root>/node<N>.raft_meta.json``), not inside it.

    A startup respawn must start from clean state.  Wiping only the data
    dirs leaves the previous attempt's persisted vote behind; a node
    that restores it stays passive (learner, never starts an election,
    never dials its peers), so the respawned cluster never elects a
    leader and the pre-ingest CREATE times out.  Callers invoke this
    only between startup respawn attempts -- mid-chaos restarts keep
    their meta, that state is the cluster's real history.  Returns the
    number of files removed.
    """
    removed = 0
    for p in pathlib.Path(root).glob("*.raft_meta.json"):
        try:
            p.unlink()
            removed += 1
        except OSError:
            pass
    return removed


def start_cluster_with_respawn(start_once, procs_with_logs, on_respawn=None,
                               max_attempts=5):
    """Run startup ``start_once()``; on a startup bind conflict only,
    respawn the whole startup with a fresh port batch.

    ``free_ports`` releases its sockets before returning, so another
    process on this shared host can take one of the allocated ports in
    the gap before a child binds it (the #155 residual).  This is
    startup handling, not a retry inside a chaos phase: it triggers
    only when a spawned process died with ``Address already in use`` in
    its log, and only before any ingest has run.  ``on_respawn`` (if
    given) runs between attempts and must kill this run's own procs,
    wipe startup state/logs and allocate the fresh batch.

    Any other failure (alive-but-not-ready timeout, a dead process with
    no bind conflict, a non-SystemExit error) propagates immediately,
    preserving the fail-fast behaviour and its log-tail printing in the
    caller's handler.  Returns ``start_once()``'s result on success.
    """
    for attempt in range(1, int(max_attempts) + 1):
        try:
            return start_once()
        except SystemExit:
            if attempt >= max_attempts or not bind_conflict(procs_with_logs):
                raise
            print(f"  startup port collision (attempt {attempt}/{max_attempts}): "
                  f"a spawned process died with Address already in use; "
                  f"respawning startup with a fresh port batch", flush=True)
            if on_respawn is not None:
                on_respawn()
    raise RuntimeError("start_cluster_with_respawn: unreachable")


def spawn(args, logpath=None, env=None):
    """Start one process in its own session (POSIX) so cleanup is exact."""
    new_session = os.name == "posix"
    if logpath is None:
        p = subprocess.Popen(args, stdout=subprocess.DEVNULL,
                             stderr=subprocess.STDOUT,
                             start_new_session=new_session, env=env)
    else:
        logf = open(logpath, "ab")
        try:
            p = subprocess.Popen(args, stdout=logf, stderr=logf,
                                 start_new_session=new_session, env=env)
        except Exception:
            logf.close()
            raise
        p._chaos_log = logf
    return p


def _close_log(p):
    logf = getattr(p, "_chaos_log", None)
    if logf is not None:
        try:
            logf.close()
        except Exception:
            pass
        try:
            del p._chaos_log
        except Exception:
            pass


def terminate(p):
    """Kill exactly ``p`` (and only its own process group), then wait."""
    if p is None:
        return
    if p.poll() is None:
        if os.name == "posix":
            try:
                os.killpg(os.getpgid(p.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError, OSError):
                try:
                    p.kill()
                except Exception:
                    pass
        else:
            try:
                p.kill()
            except Exception:
                pass
    try:
        p.wait(timeout=15)
    except Exception:
        try:
            p.kill()
            p.wait(timeout=5)
        except Exception:
            pass
    _close_log(p)


def terminate_all(procs):
    """``procs`` may be a dict or an iterable of Popen objects."""
    values = procs.values() if isinstance(procs, dict) else procs
    for p in list(values):
        terminate(p)


def unhang(p):
    """SIGCONT a process previously stopped with SIGSTOP (POSIX only)."""
    if os.name != "posix" or p is None or p.poll() is not None:
        return
    try:
        os.kill(p.pid, signal.SIGCONT)
    except (ProcessLookupError, PermissionError, OSError):
        pass


def hang(p):
    if os.name != "posix" or p is None or p.poll() is not None:
        return
    os.kill(p.pid, signal.SIGSTOP)


# ---------------------------------------------------------------------------
# Pure invariant predicates
# ---------------------------------------------------------------------------

def expected_sums(n, row_fn, start=0):
    px = 0.0
    qty = 0
    for i in range(start, n):
        _ts, _sym, p, q = row_fn(i)
        px += p
        qty += q
    return round(px, 4), qty


def check_prefix(got_px, got_qty, n, row_fn, tag="", tol=1e-6):
    """None iff the observed sums are exactly rows[0:n].  An extra row or a
    lost row both make the sums diverge from the deterministic prefix."""
    exp_px, exp_qty = expected_sums(n, row_fn)
    if got_px is None or got_qty is None:
        return f"{tag}: NULL sums at n={n}"
    if (abs(got_px - exp_px) > tol * max(1.0, abs(exp_px))
            or got_qty != exp_qty):
        return (f"{tag}: PREFIX MISMATCH at n={n}: "
                f"got=({got_px}, {got_qty}) expected=({exp_px}, {exp_qty})")
    return None


def check_acked(count, acked_min, tag=""):
    if count < acked_min:
        return f"{tag}: LOST ACKED WRITES count={count} < acked={acked_min}"
    return None


def check_batch(count, batch, tag=""):
    if count % batch:
        return f"{tag}: PARTIAL STATEMENT count={count} not multiple of {batch}"
    return None


def reconcile_retry(count, lo, hi):
    """Decide what a retrying ingest thread may do after a failed batch.

    Precondition (the harness invariant): this thread is the only writer,
    and the leader's row count is the exact length of the deterministic
    prefix it holds -- verified before the retrying phase starts and kept
    true by every batch boundary below. A failed execute is therefore
    reconciled against the leader count, never retried blindly:

    * ``count == lo`` -- the batch never landed; retrying cannot duplicate.
    * ``count == hi`` -- the batch landed but its ack failed (e.g. an
      ack-mode timeout after log+apply); advance without re-executing,
      or the retry duplicates the batch.
    * anything else -- a partial batch, a batch beyond ``hi``, or a count
      below ``lo`` (rows lost): fail loudly instead of guessing.
    """
    if count == lo:
        return "retry"
    if count == hi:
        return "advance"
    return "fail"


def monitor_status(error, alive, batches, last_batches, quiet_s, hang_after_s=20):
    """Classify a bounded ingest run (used by disk-full mode).

    ``stopped`` means the client saw an error or the server died;
    ``progressing`` means statements are still completing (the size limit
    has not engaged yet); ``hung`` means no progress for ``hang_after_s``
    while the server is still up; ``idle`` is the grace period before a
    stall counts as a hang.  Distinguishing ``progressing`` from ``hung``
    avoids the false "ingest stuck" verdict when a slow run simply had not
    reached the RLIMIT within the test window.
    """
    if error or not alive:
        return "stopped"
    if batches > last_batches:
        return "progressing"
    if quiet_s >= hang_after_s:
        return "hung"
    return "idle"


def check_divergence(snaps, keys, tag=""):
    """Compare the same keys across every node snapshot.  Returns a list of
    messages (empty iff every node agrees), so a diverged follower is caught
    even when the reference node itself looks self-consistent."""
    names = list(snaps)
    if not names:
        return []
    ref_name = names[0]
    ref = snaps[ref_name]
    out = []
    for name in names[1:]:
        for key in keys:
            if snaps[name].get(key) != ref.get(key):
                out.append(f"{tag}: DIVERGENCE {key}: {ref_name} vs {name}")
    return out


def check_client_history(name, snap, history, fail_fn):
    """Replay a client history against one node's snapshot (failover_chaos).
    Every acked effect must be present, every rejected effect absent."""
    ins_ids = {r[0] for r in snap.get("ins", []) if r and isinstance(r[0], int)}
    cp_ids = {r[0] for r in snap.get("cp", []) if r and isinstance(r[0], int)}
    del_ids = {r[0] for r in snap.get("del", []) if r and isinstance(r[0], int)}
    cols = {r[0] for r in snap.get("ddl_cols", [])}
    tables = {r[0] for r in snap.get("dropme", []) + snap.get("rn", [])}
    seq_ids = [r[0] for r in snap.get("seq", [])
               if r and isinstance(r[0], int)]
    if len(seq_ids) != len(set(seq_ids)):
        fail_fn(f"DUPLICATE SERIAL VALUES on {name}")
    for h in history:
        op, d, outcome = h["op"], h["detail"], h["outcome"]
        if op == "insert":
            ids = set(d["ids"])
            if outcome == "acked" and not ids <= ins_ids:
                fail_fn(f"LOST ACKED insert {d['ids']} on {name}")
            if outcome == "rejected" and ids & ins_ids:
                fail_fn(f"REJECTED insert present {d['ids']} on {name}")
        elif op == "copy":
            ids = set(d["ids"])
            if outcome == "acked" and not ids <= cp_ids:
                fail_fn(f"LOST ACKED copy {d['ids']} on {name}")
            if outcome == "rejected" and ids & cp_ids:
                fail_fn(f"REJECTED copy present {d['ids']} on {name}")
        elif op == "delete" and not d.get("noop"):
            x = d["id"]
            if outcome == "acked" and x in del_ids:
                fail_fn(f"RESURRECTED ROW: acked DELETE {x} still present on {name}")
            if outcome == "rejected" and x not in del_ids:
                fail_fn(f"REJECTED delete removed row {x} on {name}")
        elif op == "serial" and outcome == "acked":
            ids = set(d.get("ids", []))
            if ids and not ids <= set(seq_ids):
                fail_fn(f"LOST ACKED serial {ids} on {name}")
        elif op == "alter":
            col = d["col"]
            if outcome == "acked" and col not in cols:
                fail_fn(f"LOST ACKED ALTER column {col} on {name}")
            if outcome == "rejected" and col in cols:
                fail_fn(f"REJECTED ALTER column {col} present on {name}")
        elif op == "drop":
            t = d["table"]
            if outcome == "acked" and t in tables:
                fail_fn(f"ACKED DROP {t} still present on {name}")
            if outcome == "rejected" and t not in tables:
                fail_fn(f"REJECTED DROP {t} absent on {name}")
        elif op == "rename":
            old, new = d["old"], d["new"]
            if outcome == "acked" and (new not in tables or old in tables):
                fail_fn(f"LOST ACKED RENAME {old}->{new} on {name}")
            if outcome == "rejected" and (old not in tables or new in tables):
                fail_fn(f"REJECTED RENAME {old}->{new} applied on {name}")


# ---------------------------------------------------------------------------
# Offline .schema / data-dir audit
# ---------------------------------------------------------------------------

def parse_schema_columns(text):
    """Parse a ``.schema`` file into ``(columns, bad_lines)``.

    ``#table``/``#version`` and other ``#`` header lines are comments (this
    is the v2 header format written by the server).  Column lines are
    ``name:type`` (v1) or ``name:type#<id>[:default=<enc>]`` (v2); numeric
    typmods such as ``numeric(10,2)`` are reduced to the base type.  Only
    genuinely malformed non-header lines are reported as ``bad_lines``.
    """
    cols = []
    bad = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("#"):
            continue
        if ":" not in line:
            bad.append(line)
            continue
        nm, rest = line.split(":", 1)
        rest = rest.split(":", 1)[0]        # drop :default=<enc>
        ty = rest.split("#", 1)[0].strip()  # drop #<id>
        if "(" in ty:
            ty = ty.split("(", 1)[0].strip()
        cols.append((nm.strip(), ty))
    return cols, bad


def audit_data_dir(root, strict, tag, fail=None, warn=None):
    """Check dictionary/column agreement under ``root``.

    ``strict=True`` (quiesced after restart): column files must agree
    exactly, sym file must end with a newline, schemas must be consistent.
    ``strict=False`` (just SIGKILLed): torn shapes are warnings, not failures.

    ``fail``/``warn`` are callbacks for human-readable output; the full list
    of problems is returned either way.
    """
    fail = fail or (lambda m: None)
    warn = warn or (lambda m: None)
    root = pathlib.Path(root)
    problems = []
    sym_path = root / "sym"
    sym_lines = []
    torn_sym = False
    if sym_path.exists():
        data = sym_path.read_bytes()
        magic = b"\xffESUYO-SYM\x02\x00"
        if data.startswith(magic):
            # Disk format v5: length-prefixed entries; a torn tail is an
            # incomplete length/payload past the last complete entry.
            off = len(magic)
            while off < len(data):
                if len(data) - off < 4:
                    torn_sym = True
                    break
                ln = int.from_bytes(data[off:off + 4], "little")
                off += 4
                if ln > len(data) - off:
                    torn_sym = True
                    break
                sym_lines.append(data[off:off + ln].decode("utf-8", errors="replace"))
                off += ln
            if torn_sym and strict:
                problems.append(f"{tag}: sym file has torn final entry")
        else:
            # Legacy line format (pre-v5 data directories).
            if data and not data.endswith(b"\n"):
                torn_sym = True
                if strict:
                    problems.append(f"{tag}: sym file has torn final line")
            text = data.decode("utf-8", errors="replace")
            sym_lines = [ln for ln in text.split("\n")]
            if sym_lines and sym_lines[-1] == "":
                sym_lines.pop()
            if torn_sym and sym_lines:
                sym_lines = sym_lines[:-1]
    n_syms = len(sym_lines)
    schemas = {}
    for date_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        if not date_dir.name[:1].isdigit():
            continue
        for tdir in sorted(p for p in date_dir.iterdir() if p.is_dir()):
            schema_file = tdir / ".schema"
            if not schema_file.exists() or schema_file.stat().st_size == 0:
                has_data = any(f.stat().st_size > 0 for f in tdir.iterdir()
                               if f.is_file() and not f.name.startswith("."))
                msg = (f"{tag}: partition {date_dir.name}/{tdir.name} has "
                       f"missing/empty .schema (orphan torn-create dir, "
                       f"holds data={has_data})")
                if has_data:
                    problems.append(msg)
                else:
                    warn(msg)
                continue
            cols, bad_lines = parse_schema_columns(
                schema_file.read_text(errors="replace"))
            for line in bad_lines:
                problems.append(f"{tag}: bad .schema line {line!r} in {tdir}")
            if not cols:
                if not bad_lines:
                    warn(f"{tag}: {tdir}: .schema has no columns (torn create)")
                continue
            normalised = []
            for nm, ty in cols:
                key = ty.strip().lower()
                normalised.append((nm, TYPE_ALIASES.get(key, key)))
            cols = normalised
            prev = schemas.setdefault(tdir.name, cols)
            if prev != cols:
                problems.append(f"{tag}: schema disagreement for {tdir.name}: "
                                f"{prev} vs {cols} at {tdir}")
            storage = tdir
            cur = tdir / "CURRENT"
            if cur.exists():
                gen = cur.read_text(errors="replace").strip()
                if gen:
                    storage = tdir / gen
                    if not storage.is_dir():
                        problems.append(
                            f"{tag}: CURRENT points at missing gen {gen} in {tdir}")
                        continue
            counts = {}
            missing = []
            for nm, ty in cols:
                f = storage / nm
                if not f.exists():
                    missing.append(nm)
                    counts[nm] = None
                    continue
                w = WIDTHS.get(ty, 8)
                size = f.stat().st_size
                if size % w != 0 and strict:
                    problems.append(
                        f"{tag}: {tdir.name}/{nm} size {size} not multiple of {w}")
                counts[nm] = size // w
                if ty == "symbol" and size > 0:
                    raw = f.read_bytes()
                    whole = len(raw) - (len(raw) % 4)
                    mx = -1
                    for off in range(0, whole, 4):
                        v = int.from_bytes(raw[off:off + 4], "little")
                        if v != 0xFFFFFFFF and v > mx:
                            mx = v
                    if mx >= n_syms:
                        msg = (f"{tag}: {tdir.name}/{nm} references symbol idx "
                               f"{mx} but dictionary has {n_syms} lines")
                        if strict:
                            problems.append(msg)
                        else:
                            warn(msg + " (pre-recovery; replay must heal)")
            present = [c for c in counts.values() if c is not None]
            if missing and any(counts.values()):
                problems.append(f"{tag}: {tdir.name} missing column files "
                                f"{missing} beside nonempty columns")
            elif missing:
                warn(f"{tag}: {tdir.name} missing column files {missing} "
                     f"beside all-empty columns (torn create)")
            if present and len(set(present)) > 1:
                msg = f"{tag}: {tdir.name} column row counts disagree: {counts}"
                if strict:
                    problems.append(msg)
                else:
                    warn(msg + " (pre-recovery torn append)")
    for p in problems:
        fail(p)
    return problems


# ---------------------------------------------------------------------------
# Fault-injection self-test: prove no invariant can pass vacuously
# ---------------------------------------------------------------------------

def self_test(verbose=True):
    """Inject the four guarded faults; return 0 iff every detector fires."""
    v = Violations()

    def saw(msg):
        v.check(msg is not None, f"detector did not fire: {msg}")

    # 1. lost acked row: the settled count is below what the client acked.
    saw(check_acked(9, 10, tag="inject/lost-acked"))

    # 2. extra row: one more row persisted than the declared prefix.
    def row(i):
        return (f"t{i}", f"S{i}", float(i), 1)

    px11 = sum(float(i) for i in range(11))
    saw(check_prefix(px11, 11, 10, row, tag="inject/extra-row"))

    # 3. diverged follower: one node's snapshot differs from its peers.
    snaps = {"n1": {"ins": [1, 2, 3]}, "n2": {"ins": [1, 2, 4]}}
    v.check(bool(check_divergence(snaps, ("ins",), tag="inject/divergence")),
            "diverged-follower detector did not fire")

    # 4. torn data file: a column file is not a whole number of values, and
    #    a missing acked row in the client history is detected as well.
    with tempfile.TemporaryDirectory() as td:
        root = pathlib.Path(td)
        part = root / "2026.12.11" / "trades"
        part.mkdir(parents=True)
        # v2 header + v2 column lines: this must NOT be a false positive.
        (part / ".schema").write_text(
            "#table 6589240559047916766\n#version 2\n"
            "ts:timestamp#1\nsym:symbol#2\npx:double#3\nqty:long#4\n")
        for nm, width in (("ts", 8), ("sym", 4), ("px", 8), ("qty", 8)):
            (part / nm).write_bytes(b"\x00" * (width * 10))
        (root / "sym").write_text("S0\n")
        clean = audit_data_dir(root, strict=True, tag="selftest-clean")
        v.check(not clean, f"v2 schema header reported as false errors: {clean[:3]}")
        with (part / "qty").open("ab") as f:
            f.write(b"\x01")
        torn = audit_data_dir(root, strict=True, tag="selftest-torn")
        v.check(any("not multiple" in p for p in torn),
                "torn-file detector did not fire")

    hist = [{"op": "insert", "detail": {"ids": [1, 2]}, "outcome": "acked"}]
    snap = {"ins": [(1,), (3,)], "cp": [], "del": [], "ddl_cols": [],
            "dropme": [], "rn": [], "seq": []}
    missed = []
    check_client_history("inject-node", snap, hist, missed.append)
    v.check(any("LOST ACKED" in m for m in missed),
            "lost-acked client-history detector did not fire")

    if verbose:
        if v:
            v.report("SELF-TEST FAILED (detectors that did not fire)", limit=50)
        else:
            print("SELF-TEST PASSED: lost-acked, extra-row, diverged-follower, "
                  "torn-file and v2-schema-header detectors all fired", flush=True)
    return 1 if v else 0


if __name__ == "__main__":
    raise SystemExit(self_test())

"""Deterministic crash-consistency models for the extra SQL surface.

This module is the part of ``crash_torture.py`` that can be unit-tested
without a server: pure row functions, replica-safe state predicates and the
binary ``COPY ... WITH (SUBSCRIBE)`` wire decoder.  The DB-facing helpers are
self-contained (they open their own psycopg connections) so the harness only
needs three calls: ``setup(port)``, a ``FeatureOps`` thread, and
``check(port, ops, tag, fail)``.

Every operation is driven with an *acked* counter.  A SIGKILL can land inside
one statement, so a check always tolerates exactly one additional unacked
operation (never a missing acked one).  Tolerances are deliberately tight: a
lost acked row, a resurrected delete, a partial update or a duplicated
subscription row all fail.
"""
import datetime
import threading
import time

try:  # pure helpers must import on hosts without the client library
    import psycopg
except ImportError:  # pragma: no cover - exercised only on the laptop
    psycopg = None

# --- deterministic shapes -------------------------------------------------
UPD_N = 200                 # upd: id 0..199, px = id (+ one round per UPDATE)
DEL_N = 200                 # del: id 0..199, deletes happen in ascending order
CMP_DAYS = ("2026-12-11", "2026-12-12", "2026-12-13")
CMP_PER_DAY = 100
ALT_N = 20                  # alt: id 0..19, ALTER ADD COLUMN c1..cN
COPY_BATCH = 25
FEED_BATCH = 25
BIN_HEADER = b"PGCOPY\n\xff\r\n\x00" + (0).to_bytes(4, "big") + (0).to_bytes(4, "big")

FEATURE_TABLES = ("upd", "del", "cmp", "alt", "copy_t", "feed")


def upd_px(i, rounds=0):
    return float(i) + rounds


def copy_px(i):
    return (i * 7919 % 100000) / 100.0


def normalise_ts(row):
    """psycopg decodes TIMESTAMP to datetime; compare as SQL text."""
    ts = row[0]
    if hasattr(ts, "strftime"):
        ts = ts.strftime("%Y-%m-%d %H:%M:%S")
    return (ts,) + tuple(row[1:])


def cmp_rows():
    """Exact expected content of ``cmp`` sorted by (ts, sym, px, n)."""
    rows = []
    for day in CMP_DAYS:
        for i in range(CMP_PER_DAY):
            ts = f"{day} 10:{i // 60:02d}:{i % 60:02d}"
            rows.append((ts, f"S{i % 7}", float(i), i))
    return sorted(rows)


def feed_row(i):
    ts = f"2026-12-11 11:{(i // 60) % 60:02d}:{i % 60:02d}"
    return (i, ts, f"S{i % 7}")


# --- binary COPY wire helpers (shared contract with docs/design/PUBSUB.md) --
def decode_pgcopy_rows(buf):
    """Decode concatenated binary COPY rows into lists of byte fields.

    Incomplete trailing rows are ignored: more CopyData may be arriving.
    """
    out = []
    if len(buf) < 19:
        return out
    pos = 19
    while pos + 2 <= len(buf):
        nf = int.from_bytes(buf[pos:pos + 2], "big", signed=True)
        pos += 2
        if nf == -1 or nf <= 0:
            break
        row = []
        for _ in range(nf):
            if pos + 4 > len(buf):
                return out
            ln = int.from_bytes(buf[pos:pos + 4], "big", signed=True)
            pos += 4
            if ln < 0:
                row.append(None)
            else:
                if pos + ln > len(buf):
                    return out
                row.append(bytes(buf[pos:pos + ln]))
                pos += ln
        out.append(row)
    return out


def subscription_envelope(row):
    """(seq, ordinal, kind, payload, values) from a subscription row."""
    if len(row) < 4:
        return None
    try:
        seq = int.from_bytes(row[0], "big", signed=True)
        ordinal = int.from_bytes(row[1], "big", signed=True)
    except (TypeError, ValueError):
        return None
    kind = (row[2] or b"").decode("utf-8", "replace")
    payload = row[3].decode("utf-8", "replace") if row[3] is not None else None
    return (seq, ordinal, kind, payload, row[4:])


def subscription_ids(rows):
    """(observed ids, note) from decoded subscription rows.

    ``I`` rows carry the projected target row, whose first column is ``id``.
    ``D``/``X`` are control rows; ``X`` ends the stream with a reason.
    """
    ids = []
    note = None
    for r in rows:
        env = subscription_envelope(r)
        if not env:
            continue
        _seq, _ord, kind, payload, vals = env
        if kind == "X":
            note = payload or "SUBSCRIBE cut off"
            break
        if kind == "I" and vals and vals[0] is not None:
            try:
                ids.append(int.from_bytes(vals[0], "big", signed=True))
            except (TypeError, ValueError):
                note = f"unparseable subscription id {vals[0]!r}"
                break
    return ids, note


# --- pure state predicates (each returns a list of violations) ------------
def check_update(min_px, max_px, count, sum_px, rounds, maybe=0, tag=""):
    """Offset is in [acked, acked+maybe]; maybe rounds were in-flight/unknown."""
    out = []
    n = UPD_N
    if count != n:
        return [f"{tag}: upd count={count} expected {n}"]
    if min_px is None or max_px is None or sum_px is None:
        return [f"{tag}: upd NULL aggregate"]
    lo = min_px - 0.0
    hi = max_px - (n - 1)
    if abs(lo - hi) > 1e-6:
        out.append(f"{tag}: upd PATCH NOT UNIFORM offset {lo}..{hi}")
    if not (rounds - 1e-9 <= lo <= rounds + maybe + 1e-9):
        out.append(f"{tag}: upd LOST ACKED UPDATE offset={lo} "
                   f"acked_rounds={rounds} maybe={maybe}")
    exp = n * (n - 1) / 2.0 + lo * n
    if abs(sum_px - exp) > 1e-6 * max(1.0, abs(exp)):
        out.append(f"{tag}: upd SUM MISMATCH got={sum_px} expected={exp}")
    return out


def check_delete(ids, del_next, maybe=0, tag=""):
    """No acked delete resurrects; at most `maybe` unknown deletes absent."""
    out = []
    acked = set(range(del_next))
    observed = set(ids)
    resurrected = sorted(observed & acked)
    if resurrected:
        out.append(f"{tag}: del RESURRECTED ACKED DELETE ids={resurrected[:5]}")
    expected = set(range(del_next, DEL_N))
    phantom = sorted(observed - expected)
    if phantom:
        out.append(f"{tag}: del PHANTOM ids={phantom[:5]}")
    missing = expected - observed
    if len(missing) > maybe:
        out.append(f"{tag}: del LOST ACKED rows missing={sorted(missing)[:5]} "
                   f"(acked_deletes={del_next} maybe={maybe})")
    return out


def check_copy(rows, copy_acked, copy_reserved, tag=""):
    """Ids are unique, < reserved, and every acked id is present.

    An unknown COPY may have landed partially: a gap above ``copy_acked``
    is allowed, but ids are never reused, so no duplicate can appear.
    """
    out = []
    ids = [rid for rid, _px in rows]
    if len(ids) != len(set(ids)):
        out.append(f"{tag}: copy_t DUPLICATE ids")
    if any(rid >= copy_reserved for rid in ids):
        out.append(f"{tag}: copy_t PHANTOM id >= reserved {copy_reserved}")
    acked = set(range(copy_acked))
    if not acked <= set(ids):
        out.append(f"{tag}: copy_t LOST ACKED ids "
                   f"{sorted(acked - set(ids))[:5]}")
    for rid, px in rows:
        if abs(px - copy_px(rid)) > 1e-9:
            out.append(f"{tag}: copy_t PREFIX MISMATCH px at {rid}: "
                       f"{px} vs {copy_px(rid)}")
            break
    return out


def check_alter(cols, alt_next, maybe=0, tag=""):
    """All acked ALTER columns present; at most `maybe` unknown extras."""
    out = []
    want = ["id"] + [f"c{i}" for i in range(1, alt_next + 1)]
    if cols[:len(want)] != want:
        out.append(f"{tag}: alt LOST ACKED COLUMN want_prefix={want} got={cols[:len(want)]}")
    if len(cols) > len(want) + maybe:
        out.append(f"{tag}: alt PHANTOM COLUMNS got={cols}")
    return out


def check_subscription(observed, feed_acked, feed_reserved, tag=""):
    """Exactly-once: acked ids present, none duplicated, id < reserved."""
    out = []
    if len(observed) != len(set(observed)):
        seen = set()
        dup = sorted({x for x in observed if x in seen or seen.add(x)})
        out.append(f"{tag}: subscription DUPLICATE ids={dup[:5]}")
    obs = set(observed)
    want = set(range(feed_acked))
    lost = sorted(want - obs)
    if lost:
        out.append(f"{tag}: subscription LOST ACKED ids={lost[:5]}")
    phantom = sorted(obs - set(range(feed_reserved)))
    if phantom:
        out.append(f"{tag}: subscription PHANTOM ids={phantom[:5]}")
    return out


_TRANSIENT_TEXT = ("closed the connection", "connection", "eof", "not leader",
                   "no leader", "ack-mode", "outcome unknown", "canceling",
                   "cancelled", "timed out", "timeout", "serialization")


def transient_error(text):
    """Kill/failover-induced transport or ack errors are 'unknown' outcomes.

    A deterministic SQL error is a real bug and must fail the run; this
    classifier keeps the two apart so the harness never masks a real fault.
    """
    low = str(text).lower()
    return any(k in low for k in _TRANSIENT_TEXT)


# --- DB helpers (own connections, autocommit, loopback only) --------------
def conn(port):
    return psycopg.connect(
        f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5",
        autocommit=True,
    )


def sql(port, text):
    with conn(port) as c:
        cur = c.execute(text)
        return cur.fetchall() if cur.description else []


def table_columns(port, table):
    try:
        with conn(port) as c:
            cur = c.execute(f"SELECT * FROM {table} LIMIT 0")
            return [d.name for d in cur.description] if cur.description else []
    except Exception:
        return None


def setup(port):
    """Create and seed the feature tables.  Idempotent across restarts."""
    stmts = [
        "CREATE TABLE IF NOT EXISTS upd (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
        "CREATE TABLE IF NOT EXISTS del (id LONG, ts TIMESTAMP, sym SYMBOL)",
        ("CREATE TABLE IF NOT EXISTS cmp "
         "(ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)"),
        "CREATE TABLE IF NOT EXISTS alt (id LONG)",
        ("CREATE TABLE IF NOT EXISTS copy_t "
         "(id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
        "CREATE TABLE IF NOT EXISTS feed (id LONG, ts TIMESTAMP, sym SYMBOL)",
    ]
    for s in stmts:
        sql(port, s)
    # Seed only when empty: a restart after a kill must not duplicate rows.
    if sql(port, "SELECT count(*) FROM upd")[0][0] == 0:
        for lo in range(0, UPD_N, 50):
            vals = ",".join(
                f"({i},'2026-12-11 10:{i // 60:02d}:{i % 60:02d}',"
                f"'S{i % 7}',{upd_px(i)},{i % 7 + 1})"
                for i in range(lo, min(lo + 50, UPD_N)))
            sql(port, "INSERT INTO upd VALUES " + vals)
    if sql(port, "SELECT count(*) FROM del")[0][0] == 0:
        for lo in range(0, DEL_N, 50):
            vals = ",".join(
                f"({i},'2026-12-12 10:{i // 60:02d}:{i % 60:02d}',"
                f"'S{i % 7}')"
                for i in range(lo, min(lo + 50, DEL_N)))
            sql(port, "INSERT INTO del VALUES " + vals)
    if sql(port, "SELECT count(*) FROM cmp")[0][0] == 0:
        for day in CMP_DAYS:
            rows = [r for r in cmp_rows() if r[0].startswith(day)]
            for lo in range(0, len(rows), 50):
                vals = ",".join(
                    f"('{ts}','{s}',{px},{n})" for ts, s, px, n in rows[lo:lo + 50])
                sql(port, "INSERT INTO cmp VALUES " + vals)
    if sql(port, "SELECT count(*) FROM alt")[0][0] == 0:
        vals = ",".join(f"({i})" for i in range(ALT_N))
        sql(port, "INSERT INTO alt VALUES " + vals)


class FeatureOps(threading.Thread):
    """Drive UPDATE/DELETE/COMPRESS/VACUUM/ALTER/COPY/feed-INSERT.

    ``port_fn`` returns the current writer port (constant in standalone,
    current leader in manual/Raft).  ``inflight`` names the operation in
    progress when a kill lands; its effect may or may not be present, but
    every operation recorded in ``state`` was acknowledged.
    """

    def __init__(self, port_fn, seed=0, state=None):
        super().__init__(daemon=True)
        self.port_fn = port_fn
        self.halt = False
        self.error = None
        self.inflight = None
        self.state = dict(state) if state is not None else {
            "upd_rounds": 0, "upd_maybe": 0,
            "del_next": 0, "del_maybe": 0,
            "cmp_done": 0, "vac_count": 0,
            "alt_next": 0, "alt_maybe": 0,
            "copy_reserved": 0, "copy_acked": 0,
            "feed_reserved": 0, "feed_acked": 0,
        }
        # position 0 is feed INSERT so a subscription check always has rows.
        self.ops = ["feed", "update", "delete", "copy", "alter", "compress",
                    "vacuum", "feed", "update", "copy"]
        self._rng = __import__("random").Random(seed * 104729 + 71)
        self._rng.shuffle(self.ops)
        # ensure the first op produces subscription rows regardless of shuffle
        if "feed" not in self.ops[:2]:
            self.ops.insert(0, "feed")

    def run(self):
        c = None
        cur_port = None
        pos = 0
        try:
            while not self.halt:
                op = self.ops[pos % len(self.ops)]
                pos += 1
                port = self.port_fn()
                if c is None or c.closed or port != cur_port:
                    if c is not None and not c.closed:
                        c.close()
                    c = conn(port)
                    cur_port = port
                self.inflight = op
                getattr(self, "_op_" + op)(c)
                self.inflight = None
                time.sleep(self._rng.uniform(0.04, 0.12))
        except Exception as e:
            self.error = repr(e)
            self.inflight = None
        finally:
            try:
                if c is not None and not c.closed:
                    c.close()
            except Exception:
                pass

    # Every op reserves its effect BEFORE executing.  If the statement
    # fails (kill / failover -> unknown outcome) the reservation stays in
    # `*_maybe` or as a gap between `*_acked` and `*_reserved`, so a later
    # op never reuses an id or assumes an update landed.

    def _op_update(self, c):
        self.state["upd_maybe"] += 1
        c.execute("UPDATE upd SET px = px + 1")
        self.state["upd_rounds"] += 1
        self.state["upd_maybe"] -= 1

    def _op_delete(self, c):
        if self.state["del_next"] >= DEL_N:
            return  # whole table deleted; stay at a stable acked state
        x = self.state["del_next"]
        self.state["del_maybe"] += 1
        c.execute(f"DELETE FROM del WHERE id = {x}")
        self.state["del_next"] = x + 1
        self.state["del_maybe"] -= 1

    def _op_copy(self, c):
        lo = self.state["copy_reserved"]
        hi = lo + COPY_BATCH
        self.state["copy_reserved"] = hi
        lines = "".join(
            f"{i}\t2026-12-11 12:{(i // 60) % 60:02d}:{i % 60:02d}\t"
            f"S{i % 7}\t{copy_px(i)}\n" for i in range(lo, hi))
        with c.cursor() as cur:
            with cur.copy("COPY copy_t FROM STDIN") as cp:
                cp.write(lines)
        # A previously failed batch leaves a permanent gap (ids are never
        # reused).  Only a contiguous batch extends the acked watermark.
        if lo == self.state["copy_acked"]:
            self.state["copy_acked"] = hi

    def _op_alter(self, c):
        n = self.state["alt_next"] + 1
        cur = c.execute("SELECT * FROM alt LIMIT 0")
        existing = [d.name for d in cur.description] if cur.description else []
        if f"c{n}" in existing:
            # A previous unknown ALTER landed; do not re-add the column.
            self.state["alt_next"] = n
            self.state["alt_maybe"] = max(0, self.state["alt_maybe"] - 1)
            return
        self.state["alt_maybe"] += 1
        c.execute(f"ALTER TABLE alt ADD COLUMN c{n} LONG")
        self.state["alt_next"] = n
        self.state["alt_maybe"] -= 1

    def _op_compress(self, c):
        day = CMP_DAYS[self.state["cmp_done"] % 2]  # never the newest day
        c.execute(f"COMPRESS TABLE cmp FOR DATE '{day}'")
        self.state["cmp_done"] += 1

    def _op_vacuum(self, c):
        c.execute("VACUUM TABLE upd")
        self.state["vac_count"] += 1

    def _op_feed(self, c):
        lo = self.state["feed_reserved"]
        hi = lo + FEED_BATCH
        self.state["feed_reserved"] = hi
        vals = ",".join(f"({i},'{feed_row(i)[1]}','{feed_row(i)[2]}')"
                        for i in range(lo, hi))
        c.execute("INSERT INTO feed VALUES " + vals)
        if lo == self.state["feed_acked"]:
            self.state["feed_acked"] = hi


def read_subscription(port, want_count, timeout=20):
    """Read a fresh SUBSCRIBE from seq 0 until ``want_count`` ids are seen.

    Returns ``(ids, note)``.  A watchdog cancels the parked COPY read so a
    stalled feed ends boundedly; the caller treats any note as a lost ack.
    """
    ids = []
    note = None
    if want_count <= 0:
        return ids, note
    c = conn(port)

    def cancel():
        try:
            c.cancel()
        except Exception:
            pass

    timer = threading.Timer(timeout, cancel)
    timer.daemon = True
    timer.start()
    try:
        with c.cursor() as cur:
            # FROM_SEQ 0 is the documented "from the beginning" sentinel:
            # without it SUBSCRIBE starts at the current publish horizon
            # and replays nothing.
            with cur.copy("COPY feed TO STDOUT WITH "
                          "(FORMAT binary, SUBSCRIBE, FROM_SEQ 0)") as cp:
                buf = bytearray()
                header_done = False
                while len(ids) < want_count:
                    data = cp.read()
                    if not data:
                        note = "SUBSCRIBE stream ended early"
                        break
                    buf.extend(data)
                    if not header_done:
                        if len(buf) < 19:
                            continue
                        del buf[:19]
                        header_done = True
                    rows = decode_pgcopy_rows(BIN_HEADER + bytes(buf))
                    consumed = 0
                    for r in rows:
                        env = subscription_envelope(r)
                        if not env:
                            break
                        consumed += 2 + sum(
                            4 + (len(v) if v is not None else 0) for v in r)
                    got, why = subscription_ids(rows)
                    ids.extend(got)
                    if why:
                        note = why
                        break
                    if consumed:
                        del buf[:consumed]
    except Exception as e:
        if note is None and not ids:
            note = f"SUBSCRIBE read error: {e!r}"
    finally:
        timer.cancel()
        try:
            c.close()
        except Exception:
            pass
    return ids, note


def failover_state(pre, after):
    """State used to check a replica promoted during a kill/failover window.

    What MUST be on the promoted replica is the pre-failover acked snapshot
    (`pre`), so all acked watermarks stay as-is.  Id ranges are the current
    reservations (`after`), and the unknown ``*_maybe`` budget for each op
    kind is widened to every op that was acked or left unknown in the window:
    any of them may have committed on the killed leader while only some
    reached the replica that got promoted.  Never weaker on acked data.
    """
    st = dict(pre)
    for k in ("copy_reserved", "feed_reserved"):
        st[k] = after[k]
    for acked_k, maybe_k in (
            ("upd_rounds", "upd_maybe"),
            ("del_next", "del_maybe"),
            ("alt_next", "alt_maybe")):
        st[maybe_k] = max(0, after[acked_k] + after[maybe_k] - pre[acked_k])
    return st


def check(port, ops, tag, fail):
    """Verify every acked extra operation survived the crash."""
    return check_state(port, ops.state, tag, fail)


def check_state(port, state, tag, fail):
    """Same as ``check`` but with an explicit (possibly snapshotted) state."""
    print(f"  {tag}: feature state={state}", flush=True)
    try:
        with conn(port) as c:
            row = c.execute(
                "SELECT min(px), max(px), count(*), sum(px) FROM upd").fetchone()
            for m in check_update(*row, state["upd_rounds"],
                                  state["upd_maybe"], tag=tag):
                fail(m)
            ids = [r[0] for r in c.execute("SELECT id FROM del ORDER BY id").fetchall()]
            for m in check_delete(ids, state["del_next"],
                                  state["del_maybe"], tag=tag):
                fail(m)
            got = [normalise_ts(r) for r in c.execute(
                "SELECT ts,sym,px,n FROM cmp ORDER BY ts,sym,n").fetchall()]
            if got != cmp_rows():
                fail(f"{tag}: cmp DIGEST MISMATCH got={len(got)} rows "
                     f"expected={len(cmp_rows())}")
            if state["cmp_done"] > 0:
                try:
                    c.execute("INSERT INTO cmp VALUES "
                              "('2026-12-11 12:00:00','S0',1.0,1)")
                    fail(f"{tag}: cmp late INSERT into compressed day succeeded")
                except Exception as e:
                    sqlstate = str(getattr(e, "sqlstate", "") or "")
                    if "55000" not in sqlstate and "closed" not in str(e).lower():
                        fail(f"{tag}: cmp late INSERT wrong error: {e!r}")
            rows = [(r[0], r[1]) for r in c.execute(
                "SELECT id,px FROM copy_t ORDER BY id").fetchall()]
            dbg_ids = [rid for rid, _ in rows]
            print(f"  {tag}: copy_t n={len(dbg_ids)} head={dbg_ids[:5]} "
                  f"tail={dbg_ids[-5:]}", flush=True)
            for m in check_copy(rows, state["copy_acked"],
                                state["copy_reserved"], tag=tag):
                fail(m)
            n = c.execute("SELECT count(*) FROM alt").fetchone()[0]
            if n != ALT_N:
                fail(f"{tag}: alt count={n} expected {ALT_N}")
    except Exception as e:
        fail(f"{tag}: feature check raised {e!r}")
        return
    cols = table_columns(port, "alt") or []
    for m in check_alter(cols, state["alt_next"],
                         state["alt_maybe"], tag=tag):
        fail(m)
    observed, note = read_subscription(port, state["feed_acked"])
    if note:
        fail(f"{tag}: {note}")
    for m in check_subscription(observed, state["feed_acked"],
                                state["feed_reserved"], tag=tag):
        fail(m)


def converged(port, state):
    """True iff all acked feature effects are visible at ``port``.

    Used by manual replication to avoid promoting a replica that has not
    yet applied the feature WAL: the harness must not turn a lag into a
    false acked-data-loss verdict.
    """
    try:
        with conn(port) as c:
            row = c.execute(
                "SELECT min(px), max(px), count(*), sum(px) FROM upd").fetchone()
            if check_update(*row, state["upd_rounds"], state["upd_maybe"]):
                return False
            ids = [r[0] for r in c.execute("SELECT id FROM del ORDER BY id")]
            if check_delete(ids, state["del_next"], state["del_maybe"]):
                return False
            got = [normalise_ts(r) for r in c.execute(
                "SELECT ts,sym,px,n FROM cmp ORDER BY ts,sym,n")]
            if got != cmp_rows():
                return False
            rows = [(r[0], r[1]) for r in c.execute(
                "SELECT id,px FROM copy_t ORDER BY id")]
            if check_copy(rows, state["copy_acked"], state["copy_reserved"]):
                return False
            if c.execute("SELECT count(*) FROM alt").fetchone()[0] != ALT_N:
                return False
        if check_alter(table_columns(port, "alt") or [],
                       state["alt_next"], state["alt_maybe"]):
            return False
        obs, note = read_subscription(port, state["feed_acked"], timeout=4)
        if note or check_subscription(obs, state["feed_acked"],
                                      state["feed_reserved"]):
            return False
        return True
    except Exception:
        return False


def wait_converged(port, state, timeout=60):
    """Poll until the feature tables at ``port`` hold every acked effect."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if converged(port, state):
            return True
        time.sleep(0.5)
    return False

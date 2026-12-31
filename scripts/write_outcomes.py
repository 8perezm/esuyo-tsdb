#!/usr/bin/env python3
"""Write-outcome tester, long tier (#689): black box over real binaries.

States the promises of the quick tier (tests/write_outcomes.rs) and
checks them by counting rows under random timing/fault choice:

  P1 retry-safe failure => nothing applied (batch included)
  P2 acknowledged       => exactly once, every node, after restart
  P3 unknown outcome    => at most once; atomic statements all/nothing
  P4 retry-on-retry-safe-codes client ends with no duplicates
  P5 nodes agree after settling (and, single mode, after restart)
  P6 every SQLSTATE seen is in the classification table below, which
     must agree with docs/reference/error-codes.mdx (checked too)

Faults: statement_timeout sweep, kill -9 mid-statement (single node
restart; cluster leader kill + operator promote + gateway recovery),
concurrent ALTER during a large insert/pipeline, stopped followers
(ack-mode timeout), gateway backend loss. Fault-inject-only hooks
(disk-full points, TX faults, ALTER fault points, engine-task panic)
are NOT reachable from a release binary and are printed NOT COVERED.

Known failures (not counted as unexpected violations, listed at the
end): #382 per-row UPDATE/DELETE...FROM partial apply on deterministic
data errors. The #688 shapes (batched INSERT prefix + 57014, gateway
whole-batch resend) are fixed and are oracle violations if seen.
Everything else unexpected fails the run (exit 2).

Usage (Linux):
  ESUYO_BIN=<release dir> PYTHONPATH=~/bench/pyclient \
  python3 scripts/write_outcomes.py [--minutes N] [--seed S]
      [--mode single|cluster|all] [--workdir DIR]
  python3 scripts/write_outcomes.py --self-test   # oracle only, no server
"""
import argparse
import collections
import datetime
import os
import pathlib
import random
import re
import select
import shutil
import socket
import subprocess
import sys
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import chaos_util as cu  # noqa: E402

REPO = pathlib.Path(__file__).resolve().parent.parent
DOCS = REPO / "services/website/src/content/docs/docs/reference/error-codes.mdx"
BASE_TS = "2026-12-11 10:00:00"

RETRY_SAFE, UNKNOWN, NOT_RETRY = "retry-safe", "unknown", "not-retry-safe"

# P6 table: (code, message-needle-or-None, class). Mirrors
# tests/write_outcomes.rs CLASSIFICATION_TABLE.
CLASSIFICATION = [
    ("40001", None, RETRY_SAFE),
    ("40003", None, UNKNOWN),
    ("40P01", None, RETRY_SAFE),
    ("55P03", None, RETRY_SAFE),
    ("25006", None, RETRY_SAFE),
    ("57P03", None, RETRY_SAFE),
    ("53300", None, RETRY_SAFE),
    ("08006", None, UNKNOWN),
    ("08007", None, UNKNOWN),
    ("57014", None, RETRY_SAFE),
    ("XX000", "ack-mode", UNKNOWN),
    ("XX000", None, UNKNOWN),
    ("53100", None, NOT_RETRY),
    ("53200", None, NOT_RETRY),
    ("58030", None, NOT_RETRY),
]
# 40003 is NOT whitelisted: the docs list it (check-first) and the
# agreement check requires this table to carry it as UNKNOWN.
ABSENT_FROM_DOCS_OK = {"08007", "XX000"}

KNOWN_382 = []      # per-row UPDATE/DELETE...FROM partial applies


def classify(code, message):
    """RetryClass for a wire error; raises on an unlisted code (P6)."""
    if not code:
        return UNKNOWN  # connection lost mid-statement: wire-unknown
    generic = None
    for c, needle, cls in CLASSIFICATION:
        if c != code:
            continue
        if needle and needle in (message or ""):
            return cls
        if needle is None:
            generic = cls
    if generic:
        return generic
    if code[:2] in ("22", "23") or code.startswith("42"):
        return NOT_RETRY
    raise ValueError(f"P6: SQLSTATE {code} not in classification table (msg: {message})")


def docs_retry_rows(text):
    start = text.find("## Can you retry?")
    if start < 0:
        raise ValueError("docs: no retry section")
    rest = text[start:]
    end = rest.find("\n## ")
    section = rest[:end]
    rows = []
    for line in section.splitlines():
        line = line.strip()
        if not line.startswith("|") or "---" in line or "Code" in line:
            continue
        cells = [c.strip() for c in line.strip("|").split("|")]
        if len(cells) < 3 or "most" in cells[0]:
            continue
        cell = cells[1].lower()
        if cell == "yes" or cell.startswith("yes,") or cell.startswith("yes "):
            cls = RETRY_SAFE
        elif cell.startswith("check first"):
            cls = UNKNOWN
        elif cell.startswith("after fixing"):
            cls = NOT_RETRY
        else:
            continue
        parts = cells[0].split("`")
        for i in range(1, len(parts), 2):
            code = parts[i].strip()
            if len(code) == 5 and code.isalnum():
                rows.append((code, f"{cells[0]} {cells[2]}", cls))
    return rows


def check_docs_agreement(text):
    rows = docs_retry_rows(text)
    if not rows:
        raise ValueError("docs: retry table parsed to zero rows")
    for code, why, cls in rows:
        match = None
        for c, needle, cc in CLASSIFICATION:
            if c == code and needle and needle in why:
                match = cc
                break
        if match is None:
            for c, needle, cc in CLASSIFICATION:
                if c == code and needle is None:
                    match = cc
                    break
        if match != cls:
            raise ValueError(f"P6: docs `{code}` ({why}) says {cls}, table says {match}")
    docs_codes = {c for c, _, _ in rows}
    for c, _, _ in CLASSIFICATION:
        if c not in docs_codes and c not in ABSENT_FROM_DOCS_OK:
            raise ValueError(f"P6: table code {c} absent from docs and not whitelisted")
    return len(rows)


# ---------------------------------------------------------------------------
# Oracle over countable rows (mirrors the Rust oracle).
# ---------------------------------------------------------------------------

class Oracle:
    """Mirror of acked state plus checks for unknown outcomes.

    `alive` maps RowKey -> cnt for rows that must exist exactly once
    with that cnt (acked history). Unknown-outcome statements are
    validated (at most once / atomicity) and then adopted into the
    mirror, so later acked checks stay exact.
    """

    def __init__(self):
        self.alive = {}
        self.violations = []
        self.unknown_stmts = []  # dicts: rows, atomic, kind, adopt fn tag
        # D1: every violation is stamped with one reproducing command.
        self.ctx_base = ""
        self.ctx_detail = ""

    def fail(self, msg):
        if self.ctx_base:
            detail = f" | {self.ctx_detail}" if self.ctx_detail else ""
            msg = f"{msg} [repro: {self.ctx_base}{detail}]"
        self.violations.append(msg)
        print(f"  VIOLATION: {msg}", flush=True)

    # --- immediate checks -------------------------------------------
    def check_no_effect(self, obs_counter, rows, tag):
        left = [r for r in rows if obs_counter.get(r, 0) > 0]
        if left:
            self.fail(f"P1 {tag}: retry-safe failure left {len(left)} row(s), e.g. {left[:3]}")
            return False
        return True

    def check_unchanged(self, obs_counter, obs_cnt, rows, tag):
        """P1 for UPDATE/DELETE: a failed statement changed no cnt
        and removed/added no row (rows still present exactly once)."""
        bad = [r for r in rows
               if obs_counter.get(r, 0) != 1 or obs_cnt.get(r) != self.alive.get(r)]
        if bad:
            self.fail(f"P1 {tag}: failed statement changed {len(bad)} row(s), e.g. {bad[:3]}")
            return False
        return True

    def check_pipeline_acks(self, obs_counter, rows, acked, tag):
        """P2 for pipelines: the acknowledged executes must be exactly
        the present rows, as a prefix, each once. `acked` is the count
        the client actually received (CommandCompletes), when known."""
        bad = False
        dups = [r for r in rows if obs_counter.get(r, 0) > 1]
        if dups:
            self.fail(f"P2 {tag}: pipeline row applied >1 time after ack: {dups[:3]}")
            bad = True
        present = [r for r in rows if obs_counter.get(r, 0) > 0]
        if present != rows[:len(present)]:
            self.fail(f"P2 {tag}: present pipeline rows are not the acked prefix "
                      f"(present={len(present)}, first missing/nonprefix at "
                      f"{[r for r in rows[:len(present)] if r not in present][:1]})")
            bad = True
        if acked is not None and len(present) != acked:
            self.fail(f"P2 {tag}: {acked} execute(s) acknowledged but "
                      f"{len(present)} row(s) present")
            bad = True
        return not bad

    # --- adoption of unknown outcomes --------------------------------
    def adopt_unknown_insert(self, obs_counter, rows, atomic, tag):
        counts = [obs_counter.get(r, 0) for r in rows]
        if any(c > 1 for c in counts):
            self.fail(f"P3 {tag}: row applied >1 time after unknown outcome: "
                      f"{[r for r, c in zip(rows, counts) if c > 1][:3]}")
        present = sum(1 for c in counts if c == 1)
        if atomic and 0 < present < len(rows):
            self.fail(f"P3 {tag}: atomic statement half-applied ({present}/{len(rows)})")
        for r, c in zip(rows, counts):
            if c == 1:
                self.alive[r] = 0

    def adopt_unknown_update(self, obs, rows, tag):
        """obs: RowKey -> cnt. Each row: mirror cnt or mirror cnt+1."""
        for r in rows:
            if r not in obs:
                self.fail(f"P3 {tag}: updated row {r} vanished")
                continue
            before = self.alive.get(r, 0)
            if obs[r] == before:
                pass
            elif obs[r] == before + 1:
                self.alive[r] = before + 1
            else:
                self.fail(f"P3 {tag}: row {r} cnt {obs[r]}, want {before} or {before + 1}")

    def adopt_unknown_delete(self, obs_counter, rows, atomic, tag):
        present = [r for r in rows if obs_counter.get(r, 0) > 0]
        counts = [obs_counter.get(r, 0) for r in rows]
        if any(c > 1 for c in counts):
            self.fail(f"P3 {tag}: delete target duplicated {tag}")
        if atomic and 0 < len(present) < len(rows):
            self.fail(f"P3 {tag}: atomic DELETE half-applied ({len(present)}/{len(rows)} present)")
        for r in rows:
            if obs_counter.get(r, 0) == 0:
                self.alive.pop(r, None)

    # --- final exact reconcile ---------------------------------------
    def reconcile_final(self, obs_counter, obs_cnt, tag, extra_allow=None):
        extra_allow = extra_allow or set()
        for r, cnt in self.alive.items():
            got = obs_counter.get(r, 0)
            if got != 1:
                self.fail(f"P2 {tag}: acked row {r} present {got} times (want 1)")
            elif obs_cnt.get(r) != cnt:
                self.fail(f"P2 {tag}: acked row {r} cnt={obs_cnt.get(r)} want {cnt}")
        for r, c in obs_counter.items():
            if r not in self.alive and r not in extra_allow:
                self.fail(f"P2 {tag}: unexpected row {r} x{c} (not in acked mirror)")


def oracle_self_test():
    v = cu.Violations()
    n = 0

    def fired(cond, label):
        nonlocal n
        n += 1
        v.check(cond, f"oracle detector did not fire: {label}")

    o = Oracle()
    rows = [(1, 1, i) for i in range(3)]
    obs = collections.Counter({rows[0]: 1})
    fired(not o.check_no_effect(obs, rows[:1], "selftest"), "P1 leftover")
    o2 = Oracle()
    o2.alive = {rows[0]: 0}
    o2.reconcile_final(collections.Counter({rows[0]: 2}), {rows[0]: 0}, "selftest")
    fired(bool(o2.violations), "P2 duplicate")
    o3 = Oracle()
    o3.adopt_unknown_insert(collections.Counter({rows[0]: 1, rows[1]: 1}), rows, True, "selftest")
    fired(bool(o3.violations), "P3 half-applied atomic")
    o4 = Oracle()
    o4.alive = {rows[0]: 0}
    o4.adopt_unknown_update({rows[0]: 5}, [rows[0]], "selftest")
    fired(bool(o4.violations), "P3 counter jump")
    o5 = Oracle()
    fired(not o5.check_pipeline_acks(
        collections.Counter({rows[0]: 1}), rows, 3, "selftest"),
        "P2 pipeline acked-vs-present")
    # classification negative + docs tamper negative
    n += 1
    try:
        classify("58P01", "odd")
        v.check(False, "P6 classify accepted unlisted code")
    except ValueError:
        pass
    tampered = ("## Can you retry?\n\n| Code | Retry | Why |\n|---|---|---|\n"
                "| `57014` | no | tampered |\n\n## Connection and login\n")
    try:
        check_docs_agreement(tampered)
        v.check(False, "P6 docs tamper accepted")
    except ValueError:
        pass
    docs = DOCS.read_text(errors="replace")
    nrows = check_docs_agreement(docs)
    print(f"docs agreement rows={nrows}", flush=True)
    print(f"ORACLE_SELF_TEST N={n} violations={len(v)}", flush=True)
    if v:
        v.report("SELF-TEST FAILED")
    else:
        print("ORACLE_SELF_TEST PASSED: every detector fired", flush=True)
    return 1 if v else 0



# ---------------------------------------------------------------------------
# Raw pgwire client for pipelined parameterized INSERTs (#689 round 4).
#
# The pipeline oracle must count what the CLIENT received: CommandComplete
# frames seen on this side of the wire before any ErrorResponse. The
# server's own error text ("N execute(s) committed") is never the oracle;
# when present it is cross-checked against the client-side count.
# ---------------------------------------------------------------------------

PIPELINE_SQL = ("INSERT INTO wo (ts, sym, case_id, stmt_id, row_id, cnt) "
                "VALUES ($1, $2, $3, $4, $5, $6)")


def pipeline_params(case, stmt, nrows):
    """Bind parameters (text format) for nrows pipeline executes."""
    return [(BASE_TS.encode(), f"S{r % 7}".encode(), str(case).encode(),
             str(stmt).encode(), str(r).encode(), b"0") for r in range(nrows)]


def _cstr(b):
    return b + b"\x00"


def _error_fields(payload):
    fields = {}
    i = 0
    while i < len(payload) and payload[i] != 0:
        code = chr(payload[i])
        j = payload.index(0, i + 1)
        fields[code] = payload[i + 1:j].decode("utf-8", "replace")
        i = j + 1
    return fields


def _claimed_committed(msg):
    m = re.search(r"(\d+) execute\(s\) committed", msg or "")
    return int(m.group(1)) if m else None


class RawPgClient:
    """Minimal trust-auth pgwire client: Parse once, then Bind/Execute
    pipelining with client-side CommandComplete counting.

    `run_pipeline` sends Bind/Execute pairs for every parameter set,
    optionally cancelling via a real CancelRequest packet once the
    client has seen `cancel_after` CommandCompletes, and returns a dict:
    {acks, code, msg, claimed, error}. `acks` is counted here, on the
    client, never taken from the server's message.
    """

    def __init__(self, port):
        self.port = port
        self.sock = None
        self._buf = bytearray()
        self.pid = 0
        self.secret = 0

    @staticmethod
    def _frame(kind, payload=b""):
        return kind + (len(payload) + 4).to_bytes(4, "big") + payload

    def _next_msg(self, timeout):
        deadline = time.monotonic() + timeout
        while True:
            if len(self._buf) >= 5:
                ln = int.from_bytes(self._buf[1:5], "big")
                if len(self._buf) >= 1 + ln:
                    kind = chr(self._buf[0])
                    payload = bytes(self._buf[5:1 + ln])
                    del self._buf[:1 + ln]
                    return kind, payload
            remain = deadline - time.monotonic()
            if remain <= 0:
                return None
            r, _, _ = select.select([self.sock], [], [], min(remain, 1.0))
            if r:
                data = self.sock.recv(65536)
                if not data:
                    raise ConnectionError("server closed the connection")
                self._buf.extend(data)

    def connect(self):
        self.sock = socket.create_connection(("127.0.0.1", self.port), timeout=10)
        body = ((196608).to_bytes(4, "big") + b"user\x00esuyo\x00"
                + b"database\x00esuyo\x00\x00")
        self.sock.sendall((len(body) + 4).to_bytes(4, "big") + body)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            m = self._next_msg(15)
            if m is None:
                raise TimeoutError("startup: no ReadyForQuery")
            kind, payload = m
            if kind == "K":
                self.pid = int.from_bytes(payload[0:4], "big", signed=True)
                self.secret = int.from_bytes(payload[4:8], "big", signed=True)
            elif kind == "R":
                auth = int.from_bytes(payload[0:4], "big")
                if auth != 0:
                    raise RuntimeError(f"unsupported auth type {auth} (tester uses trust)")
            elif kind == "E":
                raise RuntimeError(f"startup error: {_error_fields(payload)}")
            elif kind == "Z":
                return

    def simple_query(self, sql):
        """Run one simple Query; return the error-fields dict or None."""
        self.sock.sendall(self._frame(b"Q", _cstr(sql.encode())))
        err = None
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            m = self._next_msg(30)
            if m is None:
                raise TimeoutError(f"simple_query {sql[:40]!r}: no ReadyForQuery")
            kind, payload = m
            if kind == "E" and err is None:
                err = _error_fields(payload)
            elif kind == "Z":
                return err

    def prepare(self):
        payload = _cstr(b"woins") + _cstr(PIPELINE_SQL.encode()) + (0).to_bytes(2, "big")
        blob = self._frame(b"P", payload) + self._frame(b"S")
        self.sock.sendall(blob)
        err = None
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            m = self._next_msg(30)
            if m is None:
                raise TimeoutError("prepare: no ReadyForQuery")
            kind, pl = m
            if kind == "E" and err is None:
                err = _error_fields(pl)
            elif kind == "Z":
                break
        if err is not None:
            raise RuntimeError(f"prepare failed: {err}")

    @staticmethod
    def _bind_execute_pair(params):
        p = _cstr(b"") + _cstr(b"woins")
        p += (1).to_bytes(2, "big") + (0).to_bytes(2, "big")
        p += len(params).to_bytes(2, "big")
        for param in params:
            p += len(param).to_bytes(4, "big") + param
        p += (0).to_bytes(2, "big")
        bind = RawPgClient._frame(b"B", p)
        exe = RawPgClient._frame(b"E", _cstr(b"") + (0).to_bytes(4, "big"))
        return bind + exe

    def send_cancel(self):
        pkt = ((16).to_bytes(4, "big") + (80877102).to_bytes(4, "big")
               + self.pid.to_bytes(4, "big", signed=True)
               + self.secret.to_bytes(4, "big", signed=True))
        with socket.create_connection(("127.0.0.1", self.port), timeout=10) as c:
            c.sendall(pkt)

    def run_pipeline(self, params_list, flush_every=None, cancel_after=None,
                     timeout_s=120):
        """Send all Bind/Execute pairs, then read frames counting
        CommandComplete ('C') client-side until ReadyForQuery.

        With `flush_every`, a Flush frame follows every that many pairs
        (the pairs are still sent ahead of reading, true pipelining).
        With `cancel_after`, a CancelRequest is sent as soon as this
        client has counted that many CommandCompletes; the remaining
        response stream (further completes, then the ErrorResponse) is
        still counted to the end.
        """
        acks = 0
        err = None
        cancel_sent = False
        synced = False

        def handle(kind, payload):
            nonlocal acks, err
            if kind == "C":
                acks += 1
            elif kind == "E" and err is None:
                err = _error_fields(payload)

        blob = bytearray()
        for i, params in enumerate(params_list):
            blob += self._bind_execute_pair(params)
            if flush_every and (i + 1) % flush_every == 0:
                blob += self._frame(b"H")
        blob += self._frame(b"S")
        synced = True
        self.sock.sendall(bytes(blob))
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            m = self._next_msg(5)
            if m is None:
                if err is not None:
                    break
                continue
            kind, payload = m
            handle(kind, payload)
            if (cancel_after is not None and not cancel_sent
                    and acks >= cancel_after):
                cancel_sent = True
                try:
                    self.send_cancel()
                except Exception:
                    pass
            if kind == "Z":
                break
        else:
            raise TimeoutError(f"pipeline: no ReadyForQuery within {timeout_s}s "
                               f"(acks={acks} err={err})")
        code = (err or {}).get("C", "") if err else ""
        msg = (err or {}).get("M", "") if err else ""
        return {"acks": acks, "code": code, "msg": msg,
                "claimed": _claimed_committed(msg), "error": err is not None,
                "cancel_sent": cancel_sent, "synced": synced}


    def run_pipeline_chunked(self, params_list, chunk=64, cancel_after=None,
                             timeout_s=120):
        """Flush-split pipeline: send `chunk` Bind/Execute pairs plus a
        Flush, read that chunk's CommandCompletes client-side, repeat.
        Once `cancel_after` CommandCompletes have been counted on this
        client, send a real CancelRequest; the following read stream
        (further completes, then the ErrorResponse) is counted to the
        end. Returns the same dict as run_pipeline."""
        acks = 0
        err = None
        sent = 0
        cancelled = False
        deadline = time.monotonic() + timeout_s

        def handle(kind, payload):
            nonlocal acks, err
            if kind == "C":
                acks += 1
            elif kind == "E" and err is None:
                err = _error_fields(payload)

        def read_until(want):
            while acks < want and err is None:
                if time.monotonic() > deadline:
                    raise TimeoutError(
                        f"chunked pipeline: timeout (acks={acks} want={want} err={err})")
                m = self._next_msg(10)
                if m is None:
                    continue
                handle(*m)

        while sent < len(params_list) and err is None:
            part = params_list[sent:sent + chunk]
            blob = bytearray()
            for params in part:
                blob += self._bind_execute_pair(params)
            blob += self._frame(b"H")
            self.sock.sendall(bytes(blob))
            sent += len(part)
            read_until(acks + len(part))
            if (cancel_after is not None and not cancelled
                    and acks >= cancel_after and sent < len(params_list)):
                cancelled = True
                try:
                    self.send_cancel()
                except Exception:
                    pass
        self.sock.sendall(self._frame(b"S"))
        while True:
            if time.monotonic() > deadline:
                raise TimeoutError(f"chunked pipeline: no ReadyForQuery (acks={acks} err={err})")
            m = self._next_msg(10)
            if m is None:
                continue
            kind, payload = m
            handle(kind, payload)
            if kind == "Z":
                break
        code = (err or {}).get("C", "") if err else ""
        msg = (err or {}).get("M", "") if err else ""
        return {"acks": acks, "code": code, "msg": msg,
                "claimed": _claimed_committed(msg), "error": err is not None,
                "cancel_sent": cancelled, "synced": True}

    def close(self):
        try:
            if self.sock is not None:
                self.sock.sendall(self._frame(b"X"))
                self.sock.close()
        except Exception:
            pass
        self.sock = None


def _fake_pipeline_runner(res, present_rows):
    """Runner stub whose pipeline client returns a fixed result dict;
    drives op_pipeline's client-ack oracle without a server."""
    class FakeClient:
        def __init__(self, port):
            self.calls = 0
            self.res = res

        def connect(self):
            pass

        def simple_query(self, sql):
            return None

        def prepare(self):
            pass

        def run_pipeline(self, params_list, flush_every=None, cancel_after=None):
            self.calls += 1
            return dict(self.res, acks=self.res["acks"])

        def run_pipeline_chunked(self, params_list, chunk=64, cancel_after=None):
            self.calls += 1
            return dict(self.res, acks=self.res["acks"])

        def close(self):
            pass

    r = Runner.__new__(Runner)
    r.mode = "single"
    r.seed = 7
    r.rng = random.Random(7)
    r.oracle = Oracle()
    r.oracle.ctx_base = "python3 scripts/write_outcomes.py --self-test"
    r.matrix = collections.Counter()
    r.attempts = collections.Counter()
    r.case_seq = 0
    r.seq_values = {}
    r._cur_route = "single"
    r.single = type("S", (), {"port": 5432})()
    r.cluster = None
    r._pipeline_cal_ms = {}
    fake = FakeClient(5432)
    r.pipeline_client_factory = lambda port: fake
    obs = collections.Counter({k: 1 for k in present_rows})
    r.leader_observed = lambda route: (obs, {k: 0 for k in obs})
    return r, fake, obs


def pipeline_client_self_test():
    """F3c/F3d equivalents for the CLIENT-side ack oracle (round 4):
    the server's stated count is never trusted, and a retry-safe code
    after client completions is a violation that is never resent."""
    v = cu.Violations()
    n = 0

    def fired(cond, label):
        nonlocal n
        n += 1
        v.check(cond, f"pipeline client-ack detector did not fire: {label}")

    # F3c: client saw 100 CommandCompletes, 50 rows present, server
    # claims "50 execute(s) committed" (matches present, lies low).
    r, fake, obs = _fake_pipeline_runner(
        {"acks": 100, "code": "40003",
         "msg": "outcome unknown: 50 execute(s) committed before the failure",
         "claimed": 50, "error": True, "cancel_sent": True},
        row_keys(1, 1, 50))
    out = r.op_pipeline("single", mode="cancel", cancel_after=100)
    fired(any("server claimed 50" in x and "100 CommandComplete" in x
              for x in r.oracle.violations),
          "F3c server-claimed-vs-client count (N=1)")
    fired(any("100 execute(s) acknowledged but 50 row(s) present" in x
              for x in r.oracle.violations),
          "F3c client acks vs present rows (N=1)")

    # F3d: client saw 163 CommandCompletes, 0 rows applied, 57014 with
    # no stated count. Must be a P1 violation and never resent.
    r, fake, obs = _fake_pipeline_runner(
        {"acks": 163, "code": "57014",
         "msg": "canceling statement due to statement timeout",
         "claimed": None, "error": True, "cancel_sent": True},
        [])
    out = r.op_pipeline("single", mode="cancel", cancel_after=163)
    fired(any("P1 insert-pipeline" in x and "client_acks=163" in x
              for x in r.oracle.violations),
          "F3d retry-safe after client completions (N=1)")
    fired(fake.calls == 1,
          "F3d batch never resent after client-acknowledged prefix (N=1)")

    # Control: honest 40003 prefix (acks == claimed == present).
    r, fake, obs = _fake_pipeline_runner(
        {"acks": 50, "code": "40003",
         "msg": "outcome unknown: 50 execute(s) committed before the failure",
         "claimed": 50, "error": True, "cancel_sent": True},
        row_keys(1, 1, 50))
    out = r.op_pipeline("single", mode="cancel", cancel_after=50)
    fired(out == "unknown" and not r.oracle.violations,
          "honest-prefix control stays clean (N=1)")
    fired(r.matrix[("insert-pipeline", "single", "cancel-after-prefix")] == 1,
          "prefix cell fired on observed prefix (N=1)")

    # Control: clean ack (acks == sent == present).
    r, fake, obs = _fake_pipeline_runner(
        {"acks": 600, "code": "", "msg": "", "claimed": None,
         "error": False, "cancel_sent": False},
        row_keys(1, 1, 600))
    out = r.op_pipeline("single", mode="plain")
    fired(out == "acked" and not r.oracle.violations,
          "clean-ack control stays clean (N=1)")

    print(f"PIPELINE_CLIENT_SELF_TEST N={n} violations={len(v)}", flush=True)
    if v:
        v.report("PIPELINE CLIENT SELF-TEST FAILED")
    else:
        print("PIPELINE_CLIENT_SELF_TEST PASSED: F3c/F3d fail the oracle", flush=True)
    return 1 if v else 0


# ---------------------------------------------------------------------------
# Row generation.
# ---------------------------------------------------------------------------

def insert_sql(case, stmt, nrows, cnt=0):
    vals = ",".join(
        f"('{BASE_TS}','S{r % 7}',{case},{stmt},{r},{cnt})" for r in range(nrows)
    )
    return (f"INSERT INTO wo (ts, sym, case_id, stmt_id, row_id, cnt) "
            f"VALUES {vals}")


def row_keys(case, stmt, nrows):
    return [(case, stmt, r) for r in range(nrows)]


def copy_payload(case, stmt, nrows):
    lines = [
        f"{BASE_TS}\tS{r % 7}\t{case}\t{stmt}\t{r}\t0" for r in range(nrows)
    ]
    return ("\n".join(lines) + "\n").encode()


# ---------------------------------------------------------------------------
# Process management (single node and manual cluster + gateway).
# ---------------------------------------------------------------------------

class SingleNode:
    def __init__(self, root, exe):
        self.root = root
        self.exe = exe
        self.dir = root / "single"
        (root).mkdir(parents=True, exist_ok=True)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.port = cu.free_port()
        self.proc = None
        self.name = "single"

    def start(self):
        self.dir.mkdir(parents=True, exist_ok=True)
        args = [self.exe, "--data-dir", str(self.dir), "--listen",
                f"127.0.0.1:{self.port}", "--auth", "trust",
                "--node-id", "single"]
        self.proc = cu.spawn(args, self.root / "single.log")
        print(f"  started single pid={self.proc.pid} port={self.port}", flush=True)
        self.wait_up()

    def wait_up(self):
        def probe():
            import psycopg
            with psycopg.connect(
                f"host=127.0.0.1 port={self.port} user=esuyo dbname=esuyo connect_timeout=5",
                autocommit=True,
            ) as c:
                c.execute("SELECT 1").fetchone()
        cu.wait_ready("single", self.port, self.proc, probe,
                      workdir=self.root, log_paths=[self.root / "single.log"])

    def kill9(self):
        cu.terminate(self.proc)
        print(f"  SIGKILL single pid={self.proc.pid}", flush=True)

    def restart(self):
        self.kill9()
        self.start()

    def stop(self):
        if self.proc:
            cu.terminate(self.proc)


class Cluster:
    """Manual leader + 2 replicas + gateway (chaos_cluster pattern)."""

    def __init__(self, root, exe, gw_exe, rng):
        self.root = root
        self.exe = exe
        self.gw_exe = gw_exe
        self.rng = rng
        self.root.mkdir(parents=True, exist_ok=True)
        self.sec = root / "secret.txt"
        self.sec.write_text("write-outcomes-secret")
        self.dirs = {"leader": root / "leader", "r1": root / "r1", "r2": root / "r2"}
        ports = cu.free_ports(7)
        self.ports = {"leader": (ports[0], ports[1]), "r1": (ports[2], ports[3]),
                      "r2": (ports[4], ports[5])}
        self.gw_port = ports[6]
        self.procs = {}
        self.leader_name = "leader"
        self._stopped = set()

    def log_paths(self):
        return [self.root / f"{n}.log" for n in ("leader", "r1", "r2", "gateway")]

    def start_node(self, name, role, follow=None):
        pg, repl = self.ports[name]
        args = [self.exe, "--data-dir", str(self.dirs[name]), "--listen",
                f"127.0.0.1:{pg}", "--auth", "trust", "--role", role,
                "--repl-listen", f"127.0.0.1:{repl}",
                "--cluster-secret-file", str(self.sec),
                "--ack-mode", "replicas=1", "--ack-timeout-ms", "2500"]
        if follow:
            args += ["--follow", follow]
        p = cu.spawn(args, self.root / f"{name}.log")
        self.procs[name] = p
        self._wait_pg(pg, name, p)
        print(f"  started {name} role={role} follow={follow} pid={p.pid}", flush=True)

    def start_gateway(self):
        nodes = []
        for name in ("leader", "r1", "r2"):
            pg, repl = self.ports[name]
            nodes += ["--node", f"127.0.0.1:{pg}@127.0.0.1:{repl}"]
        args = [self.gw_exe, "--listen", f"127.0.0.1:{self.gw_port}",
                "--auth", "trust", "--backend-auth", "trust",
                "--backend-user", "esuyo",
                "--cluster-secret-file", str(self.sec),
                "--poll-interval-ms", "200", "--max-lag-records", "1000000"] + nodes
        p = cu.spawn(args, self.root / "gateway.log")
        self.procs["gateway"] = p
        self._wait_pg(self.gw_port, "gateway", p)
        print(f"  started gateway pid={p.pid}", flush=True)

    def _wait_pg(self, port, name, proc=None):
        def probe():
            import psycopg
            with psycopg.connect(
                f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5",
                autocommit=True,
            ) as c:
                c.execute("SELECT 1").fetchone()
        cu.wait_ready(name, port, proc, probe, workdir=self.root,
                      log_paths=self.log_paths(), print_context=False)

    def start_all(self):
        leader_repl = f"127.0.0.1:{self.ports['leader'][1]}"
        self.start_node("leader", "leader")
        self.start_node("r1", "replica", follow=leader_repl)
        self.start_node("r2", "replica", follow=leader_repl)
        self.start_gateway()

    def hard_kill(self, name):
        p = self.procs[name]
        cu.terminate(p)
        print(f"  killed {name} (pid {p.pid})", flush=True)

    def hang(self, name):
        cu.hang(self.procs[name])
        self._stopped.add(name)
        print(f"  SIGSTOP {name}", flush=True)

    def unhang(self, name):
        cu.unhang(self.procs[name])
        self._stopped.discard(name)
        print(f"  SIGCONT {name}", flush=True)

    def admin(self, name, op, arg=""):
        _, repl = self.ports[name]
        cmd = [self.exe, "admin", "--addr", f"127.0.0.1:{repl}", op,
               "--cluster-secret-file", str(self.sec)]
        if arg:
            cmd.insert(4, arg)
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        return out

    def applied_seq(self, name):
        out = self.admin(name, "status")
        for line in out.stdout.splitlines():
            if line.startswith("applied_seq="):
                return int(line.split("=", 1)[1])
        raise RuntimeError(f"no applied_seq from {name}: {out.stdout!r} {out.stderr!r}")

    def promote_new_leader(self):
        """Kill current leader already done by caller; promote the
        most-caught-up surviving replica, re-point the other replica
        and restart the old leader as a replica. Returns new name."""
        old = self.leader_name
        survivors = [n for n in ("leader", "r1", "r2") if n != old]
        seqs = {}
        for n in survivors:
            try:
                seqs[n] = self.applied_seq(n)
            except Exception as e:
                print(f"  applied_seq {n} failed: {e}", flush=True)
        new = max(seqs, key=seqs.get)
        out = self.admin(new, "promote")
        assert out.returncode == 0 and "promoted" in out.stdout, out.stdout + out.stderr
        self.leader_name = new
        new_repl = f"127.0.0.1:{self.ports[new][1]}"
        print(f"  promoted {new} (seqs={seqs}); old leader {old}", flush=True)
        other = [n for n in survivors if n != new][0]
        self.hard_kill(other)
        self.start_node(other, "replica", follow=new_repl)
        self.start_node(old, "replica", follow=new_repl)
        return new

    def node_port(self, name):
        return self.ports[name][0]

    def stop_all(self):
        for name in list(self._stopped):
            self.unhang(name)
        for p in list(self.procs.values()):
            cu.terminate(p)


# ---------------------------------------------------------------------------
# Runner.
# ---------------------------------------------------------------------------

class Runner:
    def __init__(self, mode, seed, minutes, workdir):
        self.mode = mode
        self.rng = random.Random(seed)
        self.deadline = time.monotonic() + minutes * 60
        self.root = pathlib.Path(workdir)
        if self.root.exists():
            shutil.rmtree(self.root)
        self.root.mkdir(parents=True)
        self.oracle = Oracle()
        self.matrix = collections.Counter()       # (op,route,fault) -> fired
        self.attempts = collections.Counter()     # (op,route,fault) -> tried
        self.case_seq = 0
        self.seq_values = {}
        self.seed = seed
        self._cur_route = ""
        self.oracle.ctx_base = (
            f"python3 scripts/write_outcomes.py --mode {mode} --seed {seed} "
            f"--minutes {minutes} --workdir {workdir}")
        self.single = None
        self.cluster = None
        self._pipeline_cal_ms = {}
        self.pipeline_client_factory = RawPgClient
        import psycopg  # noqa: F401  (fail early with a clear error)
        self._psycopg = psycopg

    def next_case(self):
        self.case_seq += 1
        self.oracle.ctx_detail = (
            f"route={getattr(self, '_cur_route', '')} case={self.case_seq}")
        return self.case_seq

    def connect(self, port, autocommit=True):
        return self._psycopg.connect(
            f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=10",
            autocommit=autocommit)

    def route_port(self, route):
        if route == "single":
            return self.single.port
        if route == "cluster-leader":
            return self.cluster.node_port(self.cluster.leader_name)
        if route == "gateway":
            return self.cluster.gw_port
        raise ValueError(route)

    def mark(self, op, route, fault, fired):
        self.attempts[(op, route, fault)] += 1
        # fault=none cells are covered by executing the op at all;
        # a real fault cell is covered only if the fault fired.
        if fired or fault == "none":
            self.matrix[(op, route, fault)] += 1

    # --- observed state ----------------------------------------------
    def observed(self, port):
        """(Counter of RowKey, {RowKey: cnt}) from one node's wo."""
        import psycopg
        with self.connect(port) as conn:
            rows = conn.execute(
                "SELECT case_id, stmt_id, row_id, cnt FROM wo").fetchall()
        counter = collections.Counter()
        cnts = {}
        for case, stmt, row, cnt in rows:
            counter[(case, stmt, row)] += 1
            cnts[(case, stmt, row)] = cnt
        return counter, cnts

    def leader_observed(self, route):
        port = self.route_port("gateway" if route == "gateway" else
                               ("single" if route == "single" else "cluster-leader"))
        return self.observed(port)

    # --- statement execution with outcome classification --------------
    def run_sql(self, route, sql, *, op, rows, atomic=True, fault="none",
                timeout_ms=None, adopt="insert", retry=True, conn=None,
                extra_check=None):
        """Execute one statement; classify; apply P1/P4/P3 bookkeeping.

        `rows` are the RowKeys the statement would create (insert-like)
        or affect. Returns outcome string: acked|retry-safe|unknown|error.
        `fired` for a fault cell is observed evidence only: a timeout
        cell fires iff a 57014 (or a 40003 converted from one) was
        actually seen; configuring a timeout that never triggers an
        error does not fire the cell.
        """
        port = self.route_port(route)
        own_conn = conn is None
        marked = False

        def mark_once(fired):
            nonlocal marked
            if not marked:
                marked = True
                self.mark(op, route, fault, fired)

        try:
            c = conn or self.connect(port)
            try:
                if timeout_ms:
                    c.execute(f"SET statement_timeout = '{timeout_ms}ms'")
                c.execute(sql)
                # clean ack: the configured fault (if any) never fired
                self._adopt_acked(rows, adopt, sql)
                mark_once(False)
                return "acked"
            except Exception as e:
                code = getattr(e, "sqlstate", None) or ""
                msg = e.diag.message_primary if getattr(e, "diag", None) else str(e)
                fired_timeout = code == "57014"
                cls = classify(code, msg)
                outcome = "retry-safe" if cls == RETRY_SAFE else (
                    "unknown" if cls == UNKNOWN else "error")
                print(f"  {op} route={route} fault={fault} -> code={code or 'conn-lost'} "
                      f"class={cls} msg={msg[:120]}", flush=True)
                if timeout_ms:
                    try:
                        c.execute("SET statement_timeout = 0")
                    except Exception:
                        pass
                # P4: a retrying client resends exactly on retry-safe.
                if outcome == "retry-safe" and retry:
                    obs, ocnts = self.leader_observed(route)
                    if adopt == "insert":
                        self.oracle.check_no_effect(obs, rows, f"{op}/{route}")
                    else:
                        self.oracle.check_unchanged(obs, ocnts, rows, f"{op}/{route}")
                    # #688 is fixed: a retry-safe code after a
                    # committed prefix is an oracle violation (the
                    # check above already recorded it).
                    mark_once(fired_timeout)
                    try:
                        # fresh timeout budget for the retry itself
                        c.execute(sql)
                        outcome = "acked"
                    except Exception as e2:
                        code2 = getattr(e2, "sqlstate", None) or ""
                        self.oracle.fail(f"P4 {op}/{route}: retry after retry-safe "
                                         f"failed again code={code2}")
                        return "error"
                elif outcome == "retry-safe":
                    obs, ocnts = self.leader_observed(route)
                    if adopt == "insert":
                        self.oracle.check_no_effect(obs, rows, f"{op}/{route}")
                    else:
                        self.oracle.check_unchanged(obs, ocnts, rows, f"{op}/{route}")
                    mark_once(fired_timeout)
                    return "retry-safe"
                if outcome == "unknown":
                    obs, cnts = self.leader_observed(route)
                    if adopt == "insert":
                        self.oracle.adopt_unknown_insert(obs, rows, atomic, f"{op}/{route}")
                    elif adopt == "update":
                        self.oracle.adopt_unknown_update(cnts, rows, f"{op}/{route}")
                    elif adopt == "delete":
                        self.oracle.adopt_unknown_delete(obs, rows, atomic, f"{op}/{route}")
                    mark_once(code in ("57014", "40003"))
                    return "unknown"
                if outcome == "error":
                    # Not-retry-safe deterministic errors: insert-like
                    # statements must have applied nothing (P1's
                    # stronger form for pre-commit errors in this
                    # tester); update-from partials are the #382 shape.
                    if adopt == "from-partial":
                        obs, cnts = self.leader_observed(route)
                        for r in rows:
                            if r in cnts and r in self.oracle.alive:
                                self.oracle.alive[r] = cnts[r]
                        KNOWN_382.append(f"{op} route={route} code={code}")
                        self.mark(op, route, "known-382-partial", True)
                    else:
                        obs, ocnts = self.leader_observed(route)
                        if adopt == "insert":
                            self.oracle.check_no_effect(obs, rows, f"{op}/{route} (error)")
                        else:
                            self.oracle.check_unchanged(obs, ocnts, rows,
                                                        f"{op}/{route} (error)")
                    mark_once(False)
                    return "error"
                # retry succeeded above
                self._adopt_acked(rows, adopt, sql)
                mark_once(fired_timeout)
                return "acked"
            finally:
                if own_conn:
                    c.close()
        except ValueError as e:
            mark_once(False)
            self.oracle.fail(str(e))
            raise

    def _adopt_acked(self, rows, adopt, sql):
        if adopt == "insert":
            for r in rows:
                self.oracle.alive[r] = 0
        elif adopt == "update":
            for r in rows:
                self.oracle.alive[r] = self.oracle.alive.get(r, 0) + 1
        elif adopt == "delete":
            for r in rows:
                self.oracle.alive.pop(r, None)
        elif adopt == "from-partial":
            pass
        else:
            raise ValueError(adopt)

    # --- operations ----------------------------------------------------
    def op_insert(self, route, fault):
        case = self.next_case()
        timeout = self._maybe_timeout(fault, 0)
        n = 5000 if timeout else self.rng.choice([1, 3, 10, 40])
        outcome = self.run_sql(route, insert_sql(case, 1, n), op="insert-multirow",
                               rows=row_keys(case, 1, n), atomic=True,
                               fault=fault, timeout_ms=timeout)
        return outcome

    def _pipeline_client(self, port):
        factory = getattr(self, "pipeline_client_factory", RawPgClient)
        return factory(port)

    def _calibrate_pipeline(self, route):
        """Measure one untimed parameterized pipeline build (ms) for
        this route, once, so timeout attempts can be set as a fraction
        of a measured duration instead of a guessed fixed timeout."""
        cal = getattr(self, "_pipeline_cal_ms", None)
        if cal is None:
            cal = self._pipeline_cal_ms = {}
        if route in cal:
            return cal[route]
        case = self.next_case()
        n = 20000
        port = self.route_port(route)
        client = self._pipeline_client(port)
        try:
            client.connect()
            err = client.simple_query("SET statement_timeout = '0ms'")
            if err:
                raise RuntimeError(f"calibration SET failed: {err}")
            client.prepare()
            t0 = time.monotonic()
            res = client.run_pipeline(pipeline_params(case, 1, n))
            dur_ms = (time.monotonic() - t0) * 1000
            print(f"  PIPELINE_CAL route={route} n={n} ms={dur_ms:.0f} "
                  f"acks={res['acks']} code={res['code'] or 'acked'}", flush=True)
            if res["error"]:
                raise RuntimeError(f"calibration pipeline errored: {res}")
            if res["acks"] != n:
                raise RuntimeError(f"calibration acks={res['acks']} != {n}")
            for r in row_keys(case, 1, n):
                self.oracle.alive[r] = 0
        finally:
            client.close()
        cal[route] = dur_ms
        return dur_ms

    def op_pipeline(self, route, mode=None, cancel_after=None):
        """Pipelined batch (#688 shape), parameterized executes.

        The acknowledged count is counted CLIENT-side in
        RawPgClient.run_pipeline (CommandComplete frames received
        before any ErrorResponse); the server's error text is never
        the oracle -- a count it states ("N execute(s) committed") is
        cross-checked against the client count, and a mismatch is a
        violation. A retry-safe code after >=1 client completion is
        a P1 violation whatever the rows say, and the batch is NEVER
        resent. Forcing modes:
          cancel   -- CancelRequest sent after the client has seen
                      `cancel_after` CommandCompletes (deterministic
                      mid-pipeline prefix);
          timeout  -- one shared statement deadline (bind parameters
                      share it) set from the measured build time;
          plain    -- no fault, full batch acked.
        `fired` for the cancel cell means a prefix actually happened
        to the client (error after >=1 completion); for the timeout
        cell it means a 57014/40003 was actually observed.
        """
        case = self.next_case()
        if mode is None:
            mode = self.rng.choice(["cancel", "cancel", "timeout", "timeout", "plain"])
        # cancel: one 8192-set deferred flush per chunked segment is
        # not required -- flush-split chunks of 64; timeout: 20000
        # sets so the calibrated deadline can land mid-append.
        n = {"plain": 600, "cancel": 8192, "timeout": 20000}[mode]
        if mode == "cancel" and cancel_after is None:
            cancel_after = self.rng.choice([128, 512, 1024, 2048, 4096])
        fault = {"cancel": "cancel-after-prefix",
                 "timeout": "statement-timeout",
                 "plain": "none"}[mode]
        timeout_ms = 0
        if mode == "timeout":
            if route == "gateway":
                # The gateway forwards binds before the backend
                # appends, so the shared deadline must also cover
                # forwarding time; sweep tiny values (the R2-F1 shape)
                # and fractions around the measured gateway duration.
                dur = self._calibrate_pipeline(route)
                # Per-flush cycles (queue a flush at the backend +
                # append it) are ~0.3-0.4 of the whole-batch duration;
                # deadlines near the total duration always ack.
                sweep = [3, max(1, int(dur * 0.30)), 35,
                         max(1, int(dur * 0.35)), 5,
                         max(1, int(dur * 0.40)), 25, 45]
                idx = getattr(self, "_gw_timeout_idx", 0)
                self._gw_timeout_idx = idx + 1
                timeout_ms = sweep[idx % len(sweep)]
            else:
                dur = self._calibrate_pipeline(route)
                timeout_ms = max(1, int(dur * self.rng.choice([0.14, 0.16, 0.18, 0.20])))
        port = self.route_port(route)
        rows_all = row_keys(case, 1, n)
        params = pipeline_params(case, 1, n)
        fired = False
        outcome = "error"
        client = None
        try:
            client = self._pipeline_client(port)
            client.connect()
            err = client.simple_query(f"SET statement_timeout = '{timeout_ms}ms'")
            if err:
                raise RuntimeError(f"pipeline SET failed: {err}")
            client.prepare()
            if mode == "cancel":
                res = client.run_pipeline_chunked(
                    params, chunk=64, cancel_after=cancel_after)
            else:
                res = client.run_pipeline(params)
            client_acks = res["acks"]
            code, msg = res["code"], res["msg"]
            claimed = res["claimed"]
            obs, _ = self.leader_observed(route)
            present_rows = [r for r in rows_all if obs.get(r, 0) > 0]
            present = len(present_rows)
            prefix = res["error"] and client_acks > 0
            print(f"  pipeline route={route} mode={mode} timeout={timeout_ms}ms "
                  f"cancel_after={cancel_after} code={code or 'acked'} "
                  f"client_acks={client_acks} claimed={claimed} "
                  f"present={present}/{n} prefix={prefix}", flush=True)
            # The server's stated count is checked against the client's.
            # The count in the error text is per deferred flush
            # (DEFERRED_MAX_SETS = 8192 sets in src/pg/extended.rs):
            # a multi-flush batch legitimately shows
            # client_acks - claimed == 8192 * (earlier acked flushes).
            # Any other disagreement is a violation (F3c: claimed 50,
            # client 100, present 50).
            if claimed is not None and (
                    claimed > client_acks
                    or (client_acks - claimed) % 8192 != 0):
                self.oracle.fail(
                    f"P2 insert-pipeline route={route}: server claimed "
                    f"{claimed} execute(s) committed but the client received "
                    f"{client_acks} CommandComplete(s)")
            if mode == "cancel":
                fired = prefix
            elif mode == "timeout":
                fired = code in ("57014", "40003")
            if not res["error"]:
                if mode == "cancel" and res["cancel_sent"]:
                    # Cancel had no effect (e.g. the gateway buffered
                    # the whole request and answered after completion):
                    # every execute was acknowledged and is present,
                    # so the data promises hold and the batch adopts
                    # as acked. `fired` stays 0 -- no prefix-error was
                    # forced through this route.
                    print(f"  pipeline route={route}: cancel after "
                          f"{cancel_after} ack(s) had no effect "
                          f"(acks={client_acks} present={present}/{n})",
                          flush=True)
                if client_acks != n:
                    self.oracle.fail(
                        f"P2 insert-pipeline route={route}: batch acked with no "
                        f"error but client received {client_acks} "
                        f"CommandComplete(s) for {n} executes "
                        f"(present={present}/{n})")
                    outcome = "error"
                else:
                    self.oracle.check_pipeline_acks(
                        obs, rows_all, client_acks, "pipeline")
                    outcome = "acked"
            else:
                cls = classify(code, msg)  # ValueError (P6) propagates
                if cls == RETRY_SAFE:
                    if client_acks > 0 or present > 0:
                        # Retry-safe after the client saw completions:
                        # a violation whatever the rows say, and the
                        # tester never resends such a batch.
                        self.oracle.fail(
                            f"P1 insert-pipeline route={route} mode={mode} "
                            f"code={code} client_acks={client_acks} "
                            f"present={present}/{n} (retry-safe after "
                            f"client-acknowledged prefix; not resent)")
                        for r in present_rows:
                            self.oracle.alive[r] = 0
                        outcome = "error"
                    else:
                        # Nothing applied and nothing acknowledged:
                        # resending the whole pipeline is safe (P4).
                        err2 = client.simple_query("SET statement_timeout = '0ms'")
                        if err2:
                            raise RuntimeError(f"pipeline resend SET failed: {err2}")
                        res2 = client.run_pipeline(params)
                        if res2["error"] or res2["acks"] != n:
                            self.oracle.fail(
                                f"P4 insert-pipeline route={route}: retry after "
                                f"retry-safe failed again code={res2['code']} "
                                f"acks={res2['acks']}")
                            outcome = "error"
                        else:
                            outcome = "acked"
                elif cls == UNKNOWN:
                    self.oracle.check_pipeline_acks(
                        obs, rows_all, client_acks, "pipeline")
                    self.oracle.adopt_unknown_insert(obs, rows_all, False, "pipeline")
                    outcome = "unknown"
                else:
                    self.oracle.check_pipeline_acks(
                        obs, rows_all, client_acks, "pipeline")
                    for r in present_rows:
                        self.oracle.alive[r] = 0
                    outcome = "error"
        except ValueError:
            raise
        except Exception as e:
            self.oracle.fail(f"pipeline {route}: {e}")
            outcome = "error"
        finally:
            if client is not None:
                client.close()
            self.mark("insert-pipeline", route, fault, fired)
        if outcome == "acked":
            for r in rows_all:
                self.oracle.alive[r] = 0
        return outcome

    def op_copy(self, route, fault):
        case = self.next_case()
        timeout = self._copy_timeout(fault)
        # a timeout fault needs a payload big enough to outlive it
        n = 2000 if timeout else self.rng.choice([1, 5, 20])
        port = self.route_port(route)
        fired = False
        try:
            with self.connect(port) as conn:
                with conn.cursor() as cur:
                    if timeout:
                        cur.execute(f"SET statement_timeout = '{timeout}ms'")
                    try:
                        with cur.copy(
                                "COPY wo (ts, sym, case_id, stmt_id, row_id, cnt) "
                                "FROM STDIN") as cp:
                            cp.write(copy_payload(case, 1, n))
                        outcome = "acked"
                    except Exception as e:
                        code = getattr(e, "sqlstate", None) or ""
                        msg = e.diag.message_primary if getattr(e, "diag", None) else str(e)
                        cls = classify(code, msg)
                        fired = timeout is not None and code == "57014"
                        print(f"  copy route={route} code={code} class={cls}", flush=True)
                        obs, _ = self.leader_observed(route)
                        if cls == RETRY_SAFE:
                            self.oracle.check_no_effect(obs, row_keys(case, 1, n), "copy")
                            if timeout:
                                try:
                                    cur.execute("SET statement_timeout = 0")
                                except Exception:
                                    pass
                            # P4 retry
                            with cur.copy(
                                    "COPY wo (ts, sym, case_id, stmt_id, row_id, cnt) "
                                    "FROM STDIN") as cp:
                                cp.write(copy_payload(case, 1, n))
                            outcome = "acked"
                        elif cls == UNKNOWN:
                            self.oracle.adopt_unknown_insert(obs, row_keys(case, 1, n),
                                                             True, "copy")
                            outcome = "unknown"
                        else:
                            self.oracle.check_no_effect(obs, row_keys(case, 1, n), "copy/error")
                            outcome = "error"
                    finally:
                        if timeout:
                            try:
                                cur.execute("SET statement_timeout = 0")
                            except Exception:
                                pass
        except ValueError:
            raise
        except Exception as e:
            self.oracle.fail(f"copy {route}: {e}")
            return "error"
        if outcome == "acked":
            for r in row_keys(case, 1, n):
                self.oracle.alive[r] = 0
        self.mark("copy-stdin", route, fault, fired or fault == "none")
        return outcome

    def op_update(self, route, fault):
        cands = [r for r in self.oracle.alive]
        if not cands:
            return "skip"
        case, stmt, row = self.rng.choice(cands)
        rows = [r for r in cands if r[0] == case and r[1] == stmt]
        sql = (f"UPDATE wo SET cnt = cnt + 1 WHERE case_id = {case} "
               f"AND stmt_id = {stmt}")
        timeout = self._maybe_timeout(fault, len(rows) * 50)
        return self.run_sql(route, sql, op="update", rows=rows, atomic=True,
                            fault=fault, timeout_ms=timeout, adopt="update")

    def op_delete(self, route, fault):
        cands = [r for r in self.oracle.alive if r[1] == 1]
        if not cands:
            return "skip"
        case = self.rng.choice(sorted({r[0] for r in cands}))
        rows = [r for r in cands if r[0] == case]
        sql = f"DELETE FROM wo WHERE case_id = {case} AND stmt_id = 1"
        timeout = self._maybe_timeout(fault, len(rows) * 50)
        return self.run_sql(route, sql, op="delete", rows=rows, atomic=True,
                            fault=fault, timeout_ms=timeout, adopt="delete")

    def op_insert_select(self, route, fault):
        cands = [r for r in self.oracle.alive if r[1] == 1]
        if not cands:
            return "skip"
        src = self.rng.choice(sorted({r[0] for r in cands}))
        case = self.next_case()
        src_rows = [r for r in cands if r[0] == src]
        sql = (f"INSERT INTO wo (ts, sym, case_id, stmt_id, row_id, cnt) "
               f"SELECT ts, sym, {case}, 1, row_id, cnt "
               f"FROM wo WHERE case_id = {src} AND stmt_id = 1")
        timeout = self._maybe_timeout(fault, len(src_rows) * 50)
        # INSERT...SELECT copies the source cnt verbatim; the generic
        # insert adoption (cnt=0) must be corrected to the source cnts.
        src_cnt = {r[2]: self.oracle.alive.get(r, 0) for r in src_rows}
        outcome = self.run_sql(route, sql, op="insert-select",
                               rows=[(case, 1, r[2]) for r in src_rows],
                               atomic=True, fault=fault, timeout_ms=timeout)
        if outcome in ("acked", "unknown"):
            for row_id, cnt in src_cnt.items():
                key = (case, 1, row_id)
                if key in self.oracle.alive:
                    self.oracle.alive[key] = cnt
        return outcome

    def op_tx(self, route):
        case = self.next_case()
        n = self.rng.choice([2, 5])
        commit = self.rng.random() < 0.6
        port = self.route_port(route)
        try:
            with self.connect(port, autocommit=False) as conn:
                conn.execute(insert_sql(case, 1, n))
                if commit:
                    conn.commit()
                    for r in row_keys(case, 1, n):
                        self.oracle.alive[r] = 0
                    self.mark("insert-explicit-tx", route, "none", True)
                    return "acked"
                conn.rollback()
                self.mark("insert-explicit-tx-rollback", route, "none", True)
                obs, _ = self.leader_observed(route)
                self.oracle.check_no_effect(obs, row_keys(case, 1, n), "tx-rollback")
                return "rolled-back"
        except Exception as e:
            self.oracle.fail(f"tx {route}: {e}")
            return "error"

    def op_alter(self, route):
        case = self.next_case()
        sql = f"ALTER TABLE wo ADD COLUMN extra{case} LONG DEFAULT 3"
        port = self.route_port(route)
        try:
            with self.connect(port) as conn:
                conn.execute(sql)
            self.mark("ddl-alter", route, "none", True)
            return "acked"
        except Exception as e:
            code = getattr(e, "sqlstate", None) or ""
            msg = e.diag.message_primary if getattr(e, "diag", None) else str(e)
            try:
                cls = classify(code, msg)
            except ValueError as ve:
                # P6: an unlisted SQLSTATE is a violation, never an
                # adoptable unknown outcome.
                self.oracle.fail(f"P6 ddl-alter route={route}: {ve}")
                self.mark("ddl-alter", route, "ack-timeout", False)
                return "error"
            if cls == UNKNOWN:
                # ack-mode timeout (XX000): logged+applied locally is
                # possible. Probe the schema instead of guessing.
                try:
                    with self.connect(port) as conn:
                        conn.execute(f"SELECT extra{case} FROM wo")
                    print(f"  alter {route}: unknown outcome but column "
                          f"extra{case} present (adopted)", flush=True)
                    self.mark("ddl-alter", route, "ack-timeout", True)
                    return "unknown"
                except Exception:
                    print(f"  alter {route}: unknown outcome, column "
                          f"extra{case} absent (adopted)", flush=True)
                    self.mark("ddl-alter", route, "ack-timeout", True)
                    return "unknown"
            self.oracle.fail(f"alter {route}: {e}")
            self.mark("ddl-alter", route, "ack-timeout", False)
            return "error"

    def op_sequence(self, route):
        case = self.next_case()
        port = self.route_port(route)
        try:
            with self.connect(port) as conn:
                conn.execute(f"CREATE SEQUENCE seq{case}")
                seen = self.seq_values.setdefault(f"seq{case}", set())
                for _ in range(5):
                    v = conn.execute(f"SELECT nextval('seq{case}')").fetchone()[0]
                    if v in seen:
                        self.oracle.fail(f"sequence seq{case} duplicate acked value {v}")
                    seen.add(v)
            self.mark("sequence-nextval", route, "none", True)
            return "acked"
        except Exception as e:
            self.oracle.fail(f"sequence {route}: {e}")
            return "error"

    def op_update_from_dup(self, route):
        """#382 shape: UPDATE...FROM where a later row errors after
        earlier per-row commits. Error must not be retry-safe."""
        case = self.next_case()
        port = self.route_port(route)
        try:
            with self.connect(port) as conn:
                conn.execute("CREATE TABLE IF NOT EXISTS srcx (case_id LONG, row_id LONG, nv LONG)")
                conn.execute(f"DELETE FROM srcx WHERE case_id = {case}")
                # target rows: two fresh acked rows
                conn.execute(insert_sql(case, 1, 2))
                for r in row_keys(case, 1, 2):
                    self.oracle.alive[r] = 0
                conn.execute(
                    f"INSERT INTO srcx VALUES ({case},0,100),({case},1,200),({case},1,201)")
                try:
                    conn.execute(
                        "UPDATE wo SET cnt = srcx.nv FROM srcx "
                        f"WHERE srcx.case_id = wo.case_id AND srcx.row_id = wo.row_id AND wo.case_id = {case}")
                    # No multiple-match error (the keyed-table contract
                    # expects one): adopt observed cnts so the mirror
                    # stays exact, and record the shape.
                    _, cnts0 = self.leader_observed(route)
                    for r in row_keys(case, 1, 2):
                        if r in cnts0:
                            self.oracle.alive[r] = cnts0[r]
                    print(f"  update-from-dup SUCCEEDED case={case} route={route} "
                          f"cnts={[cnts0.get(r) for r in row_keys(case, 1, 2)]}", flush=True)
                    KNOWN_382.append(f"update-from-dup-succeeded route={route} case={case}")
                    self.mark("update-from", route, "known-382-partial", True)
                    return "acked"
                except Exception as e:
                    code = getattr(e, "sqlstate", None) or ""
                    msg = e.diag.message_primary if getattr(e, "diag", None) else str(e)
                    cls = classify(code, msg)
                    obs, cnts = self.leader_observed(route)
                    for r in row_keys(case, 1, 2):
                        if r in cnts:
                            self.oracle.alive[r] = cnts[r]
                    print(f"  update-from-dup case={case} route={route} code={code} class={cls} "
                          f"cnts={[cnts.get(r) for r in row_keys(case, 1, 2)]}", flush=True)
                    if cls == RETRY_SAFE:
                        KNOWN_382.append(f"update-from route={route} code={code} partial")
                        self.mark("update-from", route, "known-382-partial", True)
                    else:
                        self.mark("update-from", route, "multiple-match", True)
                    return "error"
        except ValueError:
            raise
        except Exception as e:
            self.oracle.fail(f"update-from {route}: {e}")
            return "error"

    def _maybe_timeout(self, fault, scale):
        if fault == "statement-timeout":
            return self.rng.choice([5, 15, 25, 40, 80])
        return None

    def _copy_timeout(self, fault):
        if fault == "statement-timeout":
            return self.rng.choice([1, 2, 3, 5, 10])
        return None

    # --- fault orchestration -------------------------------------------
    def op_kill_mid_insert(self, route):
        """Big insert in a thread; kill the node/leader mid-flight."""
        case = self.next_case()
        n = 4000
        rows = row_keys(case, 1, n)
        port = self.route_port(route)
        result = {}

        def worker():
            try:
                with self.connect(port) as conn:
                    conn.execute(insert_sql(case, 1, n))
                result["outcome"] = "acked"
            except Exception as e:
                result["code"] = getattr(e, "sqlstate", None) or ""
                result["msg"] = e.diag.message_primary if getattr(e, "diag", None) else str(e)
                result["outcome"] = "error"

        th = threading.Thread(target=worker, daemon=True)
        th.start()
        time.sleep(self.rng.uniform(0.005, 0.15))
        fired = False
        if route == "single":
            self.single.kill9()
            self.single.start()
            # table may need... data dir persists; wo exists.
        else:
            # cluster-leader or gateway: kill leader, promote replica.
            self.cluster.hard_kill(self.cluster.leader_name)
            self.cluster.promote_new_leader()
        th.join(timeout=90)
        obs_port = self.route_port("single" if route == "single" else "cluster-leader")
        try:
            obs, _ = self.observed(obs_port)
        except Exception as e:
            self.oracle.fail(f"kill-reconcile {route}: cannot read back: {e}")
            return "error"
        outcome = result.get("outcome", "thread-lost")
        if outcome == "acked":
            for r in rows:
                if obs.get(r, 0) == 1:
                    self.oracle.alive[r] = 0
            dups = [r for r in rows if obs.get(r, 0) > 1]
            if dups:
                self.oracle.fail(f"P2 kill-{route}: acked insert duplicated "
                                 f"{len(dups)} row(s), e.g. {dups[:3]}")
            # partial acked insert impossible in one thread unless completed
            present = sum(1 for r in rows if obs.get(r, 0) > 0)
            if present != n:
                self.oracle.fail(f"P3 kill-{route}: acked but {present}/{n} present")
            self.mark("insert-multirow", route, "kill-mid-statement", False)
            return "acked"
        # error during kill: unknown outcome, atomic statement.
        code = result.get("code", "")
        fired = True
        try:
            cls = classify(code, result.get("msg", ""))
        except ValueError as e:
            self.oracle.fail(str(e))
            cls = UNKNOWN
        if cls == RETRY_SAFE:
            # A failure here is a real P1 violation (#688 fixed);
            # check_no_effect records it and the run reports FAILED.
            self.oracle.check_no_effect(obs, rows, f"kill-{route}")
            outcome = "retry-safe"
        else:
            self.oracle.adopt_unknown_insert(obs, rows, True, f"kill-{route}")
            outcome = "unknown"
        self.mark("insert-multirow", route, "kill-mid-statement", fired)
        return outcome

    def op_concurrent_alter(self, route):
        case = self.next_case()
        n = 3000
        rows = row_keys(case, 1, n)
        port = self.route_port(route)
        result = {}

        def worker():
            try:
                with self.connect(port) as conn:
                    conn.execute(insert_sql(case, 1, n))
                result["outcome"] = "acked"
            except Exception as e:
                result["code"] = getattr(e, "sqlstate", None) or ""
                result["msg"] = e.diag.message_primary if getattr(e, "diag", None) else str(e)
                result["outcome"] = "error"

        th = threading.Thread(target=worker, daemon=True)
        th.start()
        time.sleep(self.rng.uniform(0.002, 0.05))
        alter_ok = False
        try:
            with self.connect(port) as conn:
                conn.execute(f"ALTER TABLE wo ADD COLUMN extraa{case} LONG DEFAULT 1")
            alter_ok = True
        except Exception as e:
            print(f"  concurrent ALTER failed (may race insert): {e}", flush=True)
        th.join(timeout=90)
        obs, _ = self.leader_observed(route)
        outcome = result.get("outcome", "thread-lost")
        fired = alter_ok and outcome != "acked"
        if outcome == "acked":
            present = sum(1 for r in rows if obs.get(r, 0) > 0)
            if present != n:
                self.oracle.fail(f"P2 concurrent-alter {route}: acked but {present}/{n}")
            for r in rows:
                self.oracle.alive[r] = 0
        else:
            code = result.get("code", "")
            cls = classify(code, result.get("msg", ""))
            if cls == RETRY_SAFE:
                # Failure is a real P1 violation (#688 fixed); the
                # check records it and the run reports FAILED.
                self.oracle.check_no_effect(obs, rows, f"concurrent-alter-{route}")
            else:
                self.oracle.adopt_unknown_insert(obs, rows, True, "concurrent-alter")
            outcome = "unknown" if cls == UNKNOWN else "error"
        self.mark("insert-multirow", route, "concurrent-alter", fired)
        return outcome

    def op_follower_stop(self):
        """Cluster only: SIGSTOP both replicas; leader insert should
        hit the ack-mode timeout (unknown) or ack after resume."""
        cl = self.cluster
        case = self.next_case()
        n = 3
        rows = row_keys(case, 1, n)
        port = cl.node_port(cl.leader_name)
        replicas = [nm for nm in ("leader", "r1", "r2") if nm != cl.leader_name]
        for nm in replicas:
            cl.hang(nm)
        result = {}

        def worker():
            try:
                with self.connect(port) as conn:
                    conn.execute(insert_sql(case, 1, n))
                result["outcome"] = "acked"
            except Exception as e:
                result["code"] = getattr(e, "sqlstate", None) or ""
                result["msg"] = e.diag.message_primary if getattr(e, "diag", None) else str(e)
                result["outcome"] = "error"

        th = threading.Thread(target=worker, daemon=True)
        th.start()
        time.sleep(4.0)
        for name in replicas:
            if name in cl._stopped:
                cl.unhang(name)
        th.join(timeout=90)
        obs, _ = self.leader_observed("cluster-leader")
        outcome = result.get("outcome", "thread-lost")
        fired = outcome != "acked" or th.is_alive() is False
        if outcome == "acked":
            # may have waited for replicas and then acked: exactly once
            for r in rows:
                self.oracle.alive[r] = 0
            missing = [r for r in rows if obs.get(r, 0) == 0]
            dups = [r for r in rows if obs.get(r, 0) > 1]
            if missing or dups:
                self.oracle.fail(f"P2 follower-stop acked: missing={len(missing)} "
                                 f"duplicated={len(dups)} (want each row exactly once)")
            fired = True  # followers were stopped during the statement
        else:
            code = result.get("code", "")
            cls = classify(code, result.get("msg", ""))
            print(f"  follower-stop code={code} class={cls} msg={result.get('msg','')[:100]}", flush=True)
            if cls == UNKNOWN:
                self.oracle.adopt_unknown_insert(obs, rows, True, "follower-stop")
            elif cls == RETRY_SAFE:
                self.oracle.check_no_effect(obs, rows, "follower-stop")
            else:
                self.oracle.adopt_unknown_insert(obs, rows, True, "follower-stop")
            fired = True
        self.mark("insert-multirow", "cluster-leader", "follower-stop-ack-timeout", fired)
        return outcome

    # --- main loops ------------------------------------------------------
    def setup_single(self):
        self.single = SingleNode(self.root, cu.find_binary("server"))
        self.single.start()
        with self.connect(self.single.port) as conn:
            conn.execute(
                "CREATE TABLE wo (ts TIMESTAMP, sym SYMBOL, case_id LONG, "
                "stmt_id LONG, row_id LONG, cnt LONG)")

    def status_value(self, name, key):
        out = self.cluster.admin(name, "status")
        for line in out.stdout.splitlines():
            if line.startswith(key + "="):
                return line.split("=", 1)[1].strip()
        return None

    def setup_cluster(self):
        exe = cu.find_binary("server")
        gw = cu.find_binary("gateway")
        self.cluster = Cluster(self.root, exe, gw, self.rng)
        self.cluster.start_all()
        # ack-mode replicas=1 cannot ack the CREATE until a replica
        # is actually connected; wait for that (chaos_cluster does
        # the same), then create with a check-first retry.
        deadline = time.time() + 90
        while time.time() < deadline:
            try:
                rc = int(self.status_value(self.cluster.leader_name,
                                           "replica_count") or 0)
            except Exception:
                rc = 0
            if rc >= 1:
                break
            time.sleep(0.3)
        leader = self.cluster.node_port(self.cluster.leader_name)
        for _attempt in range(30):
            try:
                with self.connect(leader) as conn:
                    conn.execute(
                        "CREATE TABLE wo (ts TIMESTAMP, sym SYMBOL, case_id LONG, "
                        "stmt_id LONG, row_id LONG, cnt LONG)")
                break
            except Exception as e:
                # ack-timeout may still have applied the CREATE
                try:
                    self.observed(leader)
                    break
                except Exception:
                    time.sleep(0.5)
                    last = e
        else:
            raise RuntimeError(f"CREATE wo on leader never succeeded: {last!r}")
        # wait until DDL visible on replicas (poll SELECT)
        for name in ("r1", "r2"):
            deadline = time.time() + 60
            while time.time() < deadline:
                try:
                    self.observed(self.cluster.node_port(name))
                    break
                except Exception:
                    time.sleep(0.3)

    ROUTES_SINGLE = ["single"]
    FAULTS = ["none", "none", "none", "statement-timeout"]

    def drive(self, routes, minutes_end):
        ops_plain = [self.op_insert, self.op_copy]
        while time.monotonic() < minutes_end:
            route = self.rng.choice(routes)
            self._cur_route = route
            action = self.rng.random()
            try:
                if action < 0.30:
                    self.op_insert(route, self.rng.choice(self.FAULTS))
                elif action < 0.40:
                    self.op_copy(route, self.rng.choice(self.FAULTS))
                elif action < 0.48:
                    self.op_update(route, self.rng.choice(self.FAULTS))
                elif action < 0.56:
                    self.op_delete(route, self.rng.choice(self.FAULTS))
                elif action < 0.62:
                    self.op_insert_select(route, self.rng.choice(self.FAULTS))
                elif action < 0.68:
                    self.op_pipeline(route)
                elif action < 0.74:
                    self.op_tx(route)
                elif action < 0.78:
                    self.op_alter(route)
                elif action < 0.82:
                    self.op_sequence(route)
                elif action < 0.86:
                    self.op_update_from_dup(route)
                elif action < 0.92:
                    self.op_concurrent_alter(route)
                elif action < 0.97:
                    self.op_kill_mid_insert(route)
                elif self.cluster is not None:
                    self.op_follower_stop()
                else:
                    self.op_insert(route, "none")
            except Exception as e:
                self.oracle.fail(f"[{route}] unhandled: {e!r}")
            # periodic P2 spot-check on the leader/single node
            if self.rng.random() < 0.15:
                try:
                    obs, cnts = self.leader_observed(route)
                    bad = [r for r, c in self.oracle.alive.items()
                           if obs.get(r, 0) > 1]
                    if bad:
                        self.oracle.fail(f"P2 periodic {route}: duplicated {bad[:3]}")
                except Exception:
                    pass

    def settle_cluster(self, timeout_s=120):
        """Poll until all node snapshots equal (or timeout)."""
        cl = self.cluster
        deadline = time.time() + timeout_s
        names = ["leader", "r1", "r2"]
        last = None
        while time.time() < deadline:
            try:
                snaps = {}
                for n in names:
                    if cl.procs.get(n) and cl.procs[n].poll() is None and n not in cl._stopped:
                        snaps[n] = self.observed(cl.node_port(n))[0]
                if len(snaps) == 3:
                    vals = list(snaps.values())
                    if vals[0] == vals[1] == vals[2]:
                        return snaps
                    last = {n: sum(s.values()) for n, s in snaps.items()}
            except Exception:
                pass
            time.sleep(0.5)
        raise RuntimeError(f"cluster did not settle in {timeout_s}s (counts={last})")

    def finish_single(self):
        # restart: acked rows exactly once after restart (P2)
        self.single.restart()
        obs, cnts = self.observed(self.single.port)
        self.oracle.reconcile_final(obs, cnts, "single-after-restart")

    def finish_cluster(self):
        snaps = self.settle_cluster()
        vals = list(snaps.values())
        if not (vals[0] == vals[1] == vals[2]):
            self.oracle.fail("P5 cluster snapshots diverged at settle")
        leader_name = self.cluster.leader_name
        obs, cnts = self.observed(self.cluster.node_port(leader_name))
        self.oracle.reconcile_final(obs, cnts, "cluster-leader-final")
        for name, snap in snaps.items():
            if snap != obs:
                self.oracle.fail(f"P5 node {name} differs from leader at settle")

    def print_matrix(self):
        keys = sorted(set(self.matrix) | set(self.attempts))
        print("MATRIX_TABLE op route fault attempts fired status", flush=True)
        for k in keys:
            fired = self.matrix.get(k, 0)
            att = self.attempts.get(k, 0)
            status = "COVERED" if fired > 0 else "NOT COVERED"
            print(f"  {k[0]} {k[1]} {k[2]} attempts={att} fired={fired} {status}", flush=True)
        print("NOT_COVERED_CELLS fault-inject-only: disk-full hooks, TX fault "
              "points, ALTER fault points, engine-task panic, WAL fsync fault "
              "(release binary has no fault-inject feature)", flush=True)
        print("NOT_COVERED_CELLS cancel-request (statement_timeout and token "
              "cancel covered in quick tier)", flush=True)

    def run(self):
        print(f"mode={self.mode} seed={self.seed} workdir={self.root}", flush=True)
        if self.mode in ("single", "all"):
            self.setup_single()
            end = min(self.deadline, time.monotonic() +
                      (self.deadline - time.monotonic()) * (0.5 if self.mode == "all" else 1.0))
            self.drive(["single"], end)
            self.finish_single()
            self.single.stop()
            print("single-mode done", flush=True)
            if self.mode == "single":
                return self.report()
        if self.mode in ("cluster", "all"):
            # fresh oracle state per mode is intentional: cases restart
            saved = self.oracle.violations
            self.oracle = Oracle()
            self.oracle.violations = saved
            self.setup_cluster()
            self.drive(["cluster-leader", "gateway"], self.deadline)
            self.finish_cluster()
            self.cluster.stop_all()
            print("cluster-mode done", flush=True)
        return self.report()

    def report(self):
        self.print_matrix()
        print(f"KNOWN_382 ({len(KNOWN_382)}):", flush=True)
        for k in KNOWN_382[:20]:
            print(f"  {k}", flush=True)
        print(f"VIOLATIONS ({len(self.oracle.violations)}):", flush=True)
        for v in self.oracle.violations[:40]:
            print(f"  {v}", flush=True)
        if self.oracle.violations:
            print("WRITE_OUTCOMES FAILED", flush=True)
            return 2
        print("WRITE_OUTCOMES PASSED (unexpected violations=0)", flush=True)
        return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=5)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--mode", choices=["single", "cluster", "all"], default="single")
    ap.add_argument("--workdir", default=None)
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()
    if args.self_test:
        return oracle_self_test() or pipeline_client_self_test()
    try:
        import psycopg  # noqa: F401
    except ImportError:
        print("psycopg not importable; set PYTHONPATH=~/bench/pyclient", flush=True)
        return 3
    workdir = args.workdir or str(
        pathlib.Path(os.environ.get("TMPDIR", "/tmp")) / f"write_outcomes_{os.getpid()}")
    runner = Runner(args.mode, args.seed, args.minutes, workdir)
    try:
        return runner.run()
    except BaseException:
        print(cu.failure_context(runner.root,
                                 [runner.root / f"{n}.log"
                                  for n in ("single", "leader", "r1", "r2", "gateway")]),
              flush=True)
        raise


if __name__ == "__main__":
    raise SystemExit(main())

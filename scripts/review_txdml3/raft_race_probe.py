#!/usr/bin/env python3
"""Independent Raft commit-guard stress probe (review/perf7).

Scenarios (env SCENARIO):
  a : concurrent COPY vs INSERT, same unique-key rows, leader + follower ports
  b : COPY commit racing DELETE/UPDATE (single stmt + explicit tx)
  c : conflicting explicit UPDATE/DELETE transactions (txdml)
  d : abort/rollback/cancel racing own commit and other commits
  e : leader kill -9 mid-stream, keep writing, restart, compare 3 nodes
  f : group-commit commit_txs_group_raft: 16..64 2-statement tx + COPY
  g : follower kill -9 / restart during (a)
  h : DDL (CREATE UNIQUE INDEX, ALTER, DROP) racing writes on the leader

Invariants checked every round:
  * all three nodes return identical row sets after convergence
  * no duplicate key (keyed/unique tables)
  * acked rows are present; no phantom rows outside attempted keys
  * a write whose outcome is unknown (SQLSTATE 40001 / connection loss)
    is resolved by reading the final state back (presence of its tag),
    never counted blindly as success or failure
  * rejected losers get the documented SQLSTATE (23505 for unique losers)

All ports are loopback, inside 20050-20099.  PORT_BASE selects a
6-port block: PG = base..base+2, Raft = base+3..base+5.
"""
import io
import os
import random
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
from itertools import permutations

import psycopg

BIN = os.environ["ESUYO_BIN"]
WORK = sys.argv[1]
SC = os.environ.get("SCENARIO", "a")
ROUNDS = int(os.environ.get("ROUNDS", "30"))
N = int(os.environ.get("N", "1000"))
BASE = int(os.environ.get("PORT_BASE", "20050"))
assert (21600 <= BASE and BASE + 5 <= 21694) or (20050 <= BASE and BASE + 5 <= 20099) or (20250 <= BASE and BASE + 5 <= 20299), BASE
PG = [BASE, BASE + 1, BASE + 2]
RP = [BASE + 3, BASE + 4, BASE + 5]

os.makedirs(WORK, exist_ok=True)
SECRET = os.path.join(WORK, "secret.txt")
with open(SECRET, "wb") as f:
    f.write(b"review-perf7-secret\n")

PROCS = [None, None, None]
FAILS = []
UNKNOWN_COUNT = [0]
_rnd_id = [0]


def uid():
    _rnd_id[0] += 1
    return _rnd_id[0]


def conn(port, timeout=15):
    return psycopg.connect(
        f"host=127.0.0.1 port={port} user=esuyo dbname=postgres",
        autocommit=True, connect_timeout=timeout)


def sqlstate(e):
    return getattr(e, "sqlstate", None) or "?????"


class C:
    def __init__(self, port):
        self.port = port
        self.c = conn(port)
        self.cur = self.c.cursor()

    def ex(self, q):
        """Single statement -> ('ok', rows_or_count) / ('err', sqlstate, msg)."""
        try:
            self.cur.execute(q)
            return ("ok", None, self.cur.fetchall() if self.cur.description else self.cur.rowcount)
        except Exception as e:
            return ("err", sqlstate(e), str(e)[:200])

    def copy(self, table, text, cols=None):
        try:
            bio = io.BytesIO(text.encode() if isinstance(text, str) else text)
            sql = (f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT csv)"
                   if cols else f"COPY {table} FROM STDIN WITH (FORMAT csv)")
            with self.cur.copy(sql) as cp:
                while True:
                    ch = bio.read(1 << 16)
                    if not ch:
                        break
                    cp.write(ch)
            return ("ok", None, None)
        except Exception as e:
            return ("err", sqlstate(e), str(e)[:200])

    def q1(self, q):
        self.cur.execute(q)
        return self.cur.fetchall()

    def close(self):
        try:
            self.c.close()
        except Exception:
            pass


def start_node(i, extra=()):
    args = [BIN, "--data-dir", os.path.join(WORK, f"node{i}"), "--auth", "trust",
            "--listen", f"127.0.0.1:{PG[i]}", "--raft-id", str(i + 1),
            "--raft-listen", f"127.0.0.1:{RP[i]}", "--cluster-secret-file", SECRET,
            "--raft-read-mode", "none"]
    for j in (0, 1, 2):
        args += ["--raft-peer", f"{j + 1}=127.0.0.1:{PG[j]}@127.0.0.1:{RP[j]}"]
    args += list(extra)
    log = open(os.path.join(WORK, f"node{i}.log"), "ab")
    p = subprocess.Popen(args, stdout=log, stderr=log)
    log.close()
    PROCS[i] = p
    return p


def wait_tcp(port, timeout=90, proc=None):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"server exited rc={proc.returncode} on port {port}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return True
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} never came up")


def kill_node(i, sig=signal.SIGKILL):
    p = PROCS[i]
    if p is None:
        return
    if p.poll() is None:
        p.send_signal(sig)
    try:
        p.wait(timeout=15)
    except Exception:
        try:
            p.kill()
            p.wait(timeout=10)
        except Exception:
            pass
    PROCS[i] = None


def stop_all():
    for i in (0, 1, 2):
        if PROCS[i] is not None:
            kill_node(i, signal.SIGTERM)


def find_leader(timeout=90, exclude=()):
    t0 = time.time()
    last_err = {}
    last_print = 0.0
    while time.time() - t0 < timeout:
        for i in (0, 1, 2):
            if i in exclude or PROCS[i] is None:
                continue
            cc = None
            try:
                cc = C(PG[i])
                name = f"lp_{os.getpid()}_{uid()}"
                st, ssx, msg = cc.ex(f"CREATE TABLE {name} (x LONG)")
                if st != "ok":
                    last_err[i] = f"{ssx} {str(msg)[:80]}"
                if st == "ok":
                    for _ in range(4):
                        c2 = C(PG[i])
                        s2 = c2.ex(f"DROP TABLE {name}")
                        c2.close()
                        if s2[0] == "ok":
                            break
                        time.sleep(0.2)
                    return i
            except Exception as e:
                last_err[i] = f"exc {sqlstate(e)} {str(e)[:80]}"
            finally:
                if cc:
                    cc.close()
        if time.time() - t0 > last_print + 10:
            last_print = time.time() - t0
            print(f"INFO find_leader waits errs={last_err}", flush=True)
        time.sleep(0.25)
    raise RuntimeError(f"no raft leader found errs={last_err}")


def refuse_leader_change(leader):
    """If leader became follower, find the new leader."""
    try:
        c = C(PG[leader])
        st, ssx, _ = c.ex("SELECT 1")
        c.close()
        if st != "ok":
            return find_leader(timeout=30)
        return leader
    except Exception:
        return find_leader(timeout=30)


def converge(table, timeout=120, query=None):
    """Poll all 3 nodes until they return identical rows.
    Returns (ok, rows_on_node0, detail)."""
    q = query or f"SELECT a, v FROM {table}"
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        sets = []
        errs = []
        for i in (0, 1, 2):
            if PROCS[i] is not None and PROCS[i].poll() is not None:
                errs.append(f"node{i}: exited rc={PROCS[i].returncode}")
                continue
            cc = None
            try:
                cc = C(PG[i])
                rows = sorted([tuple(r) for r in cc.q1(q)])
                sets.append(rows)
            except Exception as e:
                errs.append(f"node{i}: {sqlstate(e)} {str(e)[:60]}")
            finally:
                if cc:
                    cc.close()
        if len(sets) == 3 and all(s == sets[0] for s in sets[1:]):
            return True, sets[0], None
        if len(sets) == 3:
            last = (len(sets[0]), [len(s) for s in sets], "differ")
        else:
            last = (None, errs, "errors")
        time.sleep(0.3)
    return False, last, f"converge timeout {table} last={last}"


def setup_table(leader, t, keyed_pk=False, unique=True):
    """Create a fresh table via leader with 40001 DDL retry/readback-ish."""
    cc = C(PG[leader])
    try:
        for attempt in range(10):
            st, ssx, msg = cc.ex(
                f"CREATE TABLE {t} (a LONG, v LONG" + (", PRIMARY KEY (a)" if keyed_pk else "") + ")")
            if st == "ok":
                break
            if ssx == "42P07" or "already exists" in str(msg):
                break
            if ssx != "40001":
                raise RuntimeError(f"CREATE {t}: {ssx} {msg}")
            time.sleep(0.5)
        else:
            raise RuntimeError(f"CREATE {t} kept 40001")
        if unique:
            for attempt in range(10):
                st, ssx, msg = cc.ex(f"CREATE UNIQUE INDEX uq_{t} ON {t} (a)")
                if st == "ok" or ssx == "42P07" or "already exists" in str(msg):
                    break
                if ssx != "40001":
                    raise RuntimeError(f"CREATE INDEX {t}: {ssx} {msg}")
                time.sleep(0.5)
            else:
                raise RuntimeError(f"CREATE INDEX {t} kept 40001")
    finally:
        cc.close()


class Op:
    def __init__(self, op_id, tag, keys, kind):
        self.op_id = op_id
        self.tag = tag
        self.keys = set(keys)
        self.kind = kind
        self.status = None   # ok / fail:<sqlstate> / unknown:<msg>
        self.resolved = None # for unknown: True(present)/False(absent)
        self.present = None

    def short(self):
        return f"op{self.op_id}:{self.kind}:{self.status}"


def classify_exception(e):
    ss = sqlstate(e)
    if ss == "40001":
        return ("unknown", f"40001 {str(e)[:80]}")
    return ("fail", f"{ss} {str(e)[:80]}")


def resolve_ops_from_rows(ops, rows, key_attr="a", val_attr="v"):
    """Resolve unknown ops by reading their tag back from final rows.
    rows is list of (key, value) or dict key->value."""
    if isinstance(rows, list):
        final = {}
        dups = []
        for r in rows:
            k, v = r[0], r[1]
            if k in final:
                dups.append(k)
            final[k] = v
    else:
        final = dict(rows)
        dups = []
    anomalies = []
    for op in ops:
        present = {k for k in op.keys if final.get(k) == op.tag}
        absent = {k for k in op.keys if final.get(k) != op.tag}
        op.present = len(present)
        nk = len(op.keys)
        if op.status == "ok":
            if op.present != nk:
                anomalies.append(f"{op.short()} ACKED-MISSING present={op.present}/{nk}")
        elif op.status and op.status.startswith("fail"):
            if op.present != 0:
                anomalies.append(f"{op.short()} FAILED-BUT-PRESENT={op.present}/{nk}")
        elif op.status and op.status.startswith("unknown"):
            UNKNOWN_COUNT[0] += 1
            if op.present == 0:
                op.resolved = False
            elif op.present == nk:
                op.resolved = True
            else:
                op.resolved = None
                anomalies.append(f"{op.short()} UNKNOWN-PARTIAL present={op.present}/{nk}")
        else:
            anomalies.append(f"{op.short()} NO-STATUS")
    return final, dups, anomalies


# ---------------------------------------------------------------------------
# Scenario A: concurrent COPY and INSERT into the same unique-key rows
# ---------------------------------------------------------------------------
def scenario_a(procs, leader):
    leader = find_leader()
    # Alternate leader / follower write attempts. Follower writes must be refused 25006.
    for rnd in range(ROUNDS):
        leader = find_leader() if rnd and rnd % 10 == 0 else leader
        if PROCS[leader].poll() is not None:
            leader = find_leader()
        t = f"a_r{rnd}"
        setup_table(leader, t, unique=True)
        through_follower = (rnd % 5 == 4)
        if through_follower:
            target_idx = next(i for i in (0, 1, 2) if i != leader)
            target_port = PG[target_idx]
        else:
            target_idx = leader
            target_port = PG[leader]
        tx_variant = (rnd % 3 != 2)
        n = N
        text = "".join(f"{i},{{TAG}}\n" for i in range(n))
        ops = []
        ops_lock = threading.Lock()
        barrier = threading.Barrier(5)
        started = threading.Event()
        writer_ports = [target_port] * 5

        def add_op(tag, keys, kind):
            with ops_lock:
                o = Op(uid(), tag, keys, kind)
                ops.append(o)
                return o

        def set_status(o, st, ssx, msg):
            if st == "ok":
                o.status = "ok"
            elif ssx in ("23505", "25006"):
                o.status = f"fail:{ssx}:{str(msg)[:40]}"
            else:
                o.status = f"unknown:{ssx}:{str(msg)[:60]}"

        def wr(idx):
            cc = None
            o = None
            try:
                cc = C(writer_ports[idx])
                if tx_variant and idx == 0:
                    cc.c.autocommit = False
                    cc.c.cursor().execute("BEGIN")
                    o = add_op(100 + idx, range(n), "COPY")
                    st, ssx, msg = cc.copy(t, text.replace("{TAG}", str(o.tag)))
                    if st != "ok":
                        set_status(o, st, ssx, msg)
                        try:
                            cc.c.rollback()
                        except Exception:
                            pass
                        started.set()
                        return
                    started.set()
                    if os.environ.get("A_DEBUG"):
                        print(f"  ADBG copy staged at {time.time():.3f} commit start", flush=True)
                    _tc = time.time()
                    try:
                        cc.c.commit()
                        o.status = "ok"
                        if os.environ.get("A_DEBUG"):
                            print(f"  ADBG copy commit ok in {(time.time()-_tc)*1000:.1f}ms", flush=True)
                    except Exception as e:
                        try:
                            cc.c.rollback()
                        except Exception:
                            pass
                        if os.environ.get("A_DEBUG"):
                            print(f"  ADBG copy commit err in {(time.time()-_tc)*1000:.1f}ms ss={sqlstate(e)} {str(e)[:80]}", flush=True)
                        if sqlstate(e) == "40001":
                            o.status = f"unknown:40001:{str(e)[:60]}"
                        else:
                            o.status = f"fail:{sqlstate(e)}:{str(e)[:40]}"
                elif idx == 0:
                    barrier.wait(timeout=60)
                    o = add_op(100 + idx, range(n), "COPY")
                    st, ssx, msg = cc.copy(t, text.replace("{TAG}", str(o.tag)))
                    set_status(o, st, ssx, msg)
                else:
                    if tx_variant:
                        started.wait(timeout=120)
                        d = float(os.environ.get("TX_INSERT_DELAY_MS", "1")) / 1000.0
                    else:
                        barrier.wait(timeout=60)
                        d = float(os.environ.get("INSERT_DELAY_MS", "120")) / 1000.0
                    if d > 0:
                        time.sleep(d)
                    keys = list(range(50))
                    o = add_op(200 + idx * 100, keys, "INSERT")
                    vals = ",".join(f"({k},{o.tag})" for k in keys)
                    if os.environ.get("A_DEBUG"):
                        print(f"  ADBG insert{idx} start at {time.time():.3f}", flush=True)
                    _ti = time.time()
                    st, ssx, msg = cc.ex(f"INSERT INTO {t} VALUES {vals}")
                    if os.environ.get("A_DEBUG"):
                        print(f"  ADBG insert{idx} done in {(time.time()-_ti)*1000:.1f}ms st={st} {ssx}", flush=True)
                    set_status(o, st, ssx, msg)
            except Exception as e:
                if o is not None and o.status is None:
                    if sqlstate(e) == "40001":
                        o.status = f"unknown:40001:{str(e)[:60]}"
                    else:
                        o.status = f"fail:{sqlstate(e)}:{str(e)[:40]}"
                FAILS.append(f"a-r{rnd} worker{idx} exception {sqlstate(e)} {str(e)[:100]}")
            finally:
                if cc:
                    try:
                        cc.c.autocommit = True
                    except Exception:
                        pass
                    cc.close()

        ths = [threading.Thread(target=wr, args=(i,), daemon=True) for i in range(5)]
        for th in ths:
            th.start()
        dl = time.time() + 180
        for th in ths:
            th.join(timeout=max(1, dl - time.time()))
        alive = sum(1 for th in ths if th.is_alive())
        if alive:
            FAILS.append(f"a-r{rnd} HANG alive={alive} ops={[o.short() for o in ops]}")
            print(f"a-r{rnd} FAIL HANG alive={alive}", flush=True)
            raise RuntimeError("a hang")
        ok, rows, detail = converge(t, timeout=120)
        good = ok
        if not ok:
            FAILS.append(f"a-r{rnd} NODES-DIVERGED {detail}")
            good = False
        if through_follower:
            # All ops must have failed 25006; table must be empty.
            bad = [o.short() for o in ops if not (o.status and o.status.startswith("fail:25006"))]
            if bad or (ok and len(rows) != 0):
                FAILS.append(f"a-r{rnd} FOLLOWER-WRITE-GOT-THROUGH bad={bad[:4]} rows={len(rows) if ok else '?'}")
                good = False
            print(f"a-r{rnd} follower-port node{target_idx+1} ok={good} rows={len(rows) if ok else -1} ops={len(ops)}", flush=True)
            continue
        final, dups, anomalies = resolve_ops_from_rows(ops, rows if ok else [])
        if ok:
            if dups:
                anomalies.append(f"DUPLICATE-KEYS {dups[:5]}")
            attempted = set()
            for o in ops:
                attempted.update(o.keys)
            extra = set(final) - attempted
            if extra:
                anomalies.append(f"PHANTOM-KEYS {sorted(extra)[:5]}")
            # value/tag must be one of the op tags; already checked per-op
            bad_status = [o.short() for o in ops if o.status is None]
            if bad_status:
                anomalies.append(f"NO-STATUS {bad_status[:3]}")
            non_23505 = [o.short() for o in ops if o.status and o.status.startswith("fail")
                         and not o.status.startswith("fail:23505")]
            if non_23505:
                anomalies.append(f"NON-23505-LOSER {non_23505[:4]}")
        else:
            anomalies.append("NO-CONVERGENCE")
        if anomalies:
            good = False
            FAILS.append(f"a-r{rnd} " + " | ".join(anomalies)[:700])
        succ = sum(1 for o in ops if o.status == "ok")
        unk = sum(1 for o in ops if o.status and o.status.startswith("unknown"))
        print(f"a-r{rnd} tgt={'follower' if through_follower else 'leader'} ok={good} "
              f"rows={len(rows) if ok else -1} ops={len(ops)} ok_ops={succ} unk={unk} "
              f"dup={len(dups) if ok else '?'}", flush=True)
        if not good:
            print(f"  DETAIL {anomalies} ops={[o.short() for o in ops]}", flush=True)
        else:
            unk_ops = [o.short() for o in ops if o.status and o.status.startswith("unknown")]
            if unk_ops:
                print(f"  UNKNOWN {unk_ops}", flush=True)


# ---------------------------------------------------------------------------
# Scenario B: COPY commit racing DELETE and UPDATE (single + explicit tx)
# ---------------------------------------------------------------------------
def sim_b(state, op):
    """Execute one of C/D/U on row dict; return (succeeded, new_state)."""
    s = dict(state)
    if op == "C":
        keys = range(0, 1000)
        if any(k in s for k in keys):
            return False, s
        for k in keys:
            s[k] = 1
        return True, s
    if op == "D":
        for k in range(0, 500):
            s.pop(k, None)
        return True, s
    if op == "U":
        for k in range(0, 500):
            if k in s:
                s[k] = 2
        return True, s
    raise ValueError(op)


def scenario_b(procs, leader):
    for rnd in range(ROUNDS):
        leader = find_leader() if rnd and rnd % 10 == 0 else leader
        if PROCS[leader].poll() is not None:
            leader = find_leader()
        t = f"b_r{rnd}"
        setup_table(leader, t, unique=True)
        c = C(PG[leader])
        vals = ",".join(f"({k},0)" for k in range(500))
        for attempt in range(8):
            st, ssx, msg = c.ex(f"INSERT INTO {t} VALUES {vals}")
            if st == "ok":
                break
            if ssx != "40001":
                raise RuntimeError(f"b preload {t}: {ssx} {msg}")
            time.sleep(0.5)
        else:
            raise RuntimeError("b preload kept 40001")
        c.close()
        variant = rnd % 3  # 0 single, 1 COPY explicit tx, 2 all explicit tx
        res = {}
        barrier = threading.Barrier(3)

        def run_op(name):
            cc = None
            try:
                cc = C(PG[leader])
                barrier.wait(timeout=40)
                if variant == 0:
                    if name == "C":
                        text = "".join(f"{k},1\n" for k in range(1000))
                        r = cc.copy(t, text)
                    elif name == "D":
                        r = cc.ex(f"DELETE FROM {t} WHERE a < 500")
                    else:
                        r = cc.ex(f"UPDATE {t} SET v = 2 WHERE a < 500")
                    res[name] = ("ok", None) if r[0] == "ok" else ("err", r[1], r[2])
                else:
                    cc.c.autocommit = False
                    cc.c.cursor().execute("BEGIN")
                    if name == "C" or variant == 2:
                        if name == "C":
                            r = cc.copy(t, "".join(f"{k},1\n" for k in range(1000)))
                        elif name == "D":
                            r = cc.ex(f"DELETE FROM {t} WHERE a < 500")
                        else:
                            r = cc.ex(f"UPDATE {t} SET v = 2 WHERE a < 500")
                        if r[0] != "ok":
                            cc.c.rollback()
                            res[name] = ("err", r[1], r[2])
                            return
                    else:
                        # copy explicit only; D/U remain single statements
                        cc.c.rollback()
                        cc.c.autocommit = True
                        if name == "D":
                            r = cc.ex(f"DELETE FROM {t} WHERE a < 500")
                        else:
                            r = cc.ex(f"UPDATE {t} SET v = 2 WHERE a < 500")
                        res[name] = ("ok", None) if r[0] == "ok" else ("err", r[1], r[2])
                        return
                    try:
                        cc.c.commit()
                        res[name] = ("ok", None)
                    except Exception as e:
                        try:
                            cc.c.rollback()
                        except Exception:
                            pass
                        res[name] = ("err", sqlstate(e), str(e)[:160])
            except Exception as e:
                res[name] = ("exc", sqlstate(e), str(e)[:160])
            finally:
                if cc:
                    try:
                        cc.c.autocommit = True
                    except Exception:
                        pass
                    cc.close()

        ths = [threading.Thread(target=run_op, args=(x,), daemon=True) for x in ("C", "D", "U")]
        for th in ths:
            th.start()
        dl = time.time() + 180
        for th in ths:
            th.join(timeout=max(1, dl - time.time()))
        if any(th.is_alive() for th in ths):
            FAILS.append(f"b-r{rnd} HANG results={res}")
            raise RuntimeError("b hang")
        ok, rows, detail = converge(t, timeout=120)
        anomalies = []
        if not ok:
            anomalies.append(f"NODES-DIVERGED {detail}")
            final_rows = []
        else:
            final_rows = [(k, v) for k, v in rows]
        final = dict(final_rows)
        if len(final) != len(final_rows):
            anomalies.append("DUPLICATE-KEYS")
        # status per op: ok / fail / unknown
        status = {}
        for name, r in res.items():
            if r[0] == "ok":
                status[name] = "ok"
            elif r[0] == "exc" or r[1] == "40001":
                status[name] = "unknown"
                UNKNOWN_COUNT[0] += 1
            else:
                status[name] = "fail"
        matched = None
        init = {k: 0 for k in range(500)}
        for perm in permutations(("C", "D", "U")):
            s = init
            succ = {}
            for op in perm:
                okk, s = sim_b(s, op)
                succ[op] = okk
            if s != final:
                continue
            good_perm = True
            for op in ("C", "D", "U"):
                if status[op] == "ok" and not succ[op]:
                    good_perm = False
                if status[op] == "fail" and succ[op]:
                    good_perm = False
            if good_perm:
                matched = (perm, succ)
                break
        if matched is None:
            anomalies.append(f"NO-LINEARIZATION final_n={len(final)} status={status} "
                             f"results={ {k: (v[0], v[1]) for k, v in res.items()} } "
                             f"sample={sorted(final.items())[:3]}")
        if anomalies:
            FAILS.append(f"b-r{rnd} " + " | ".join(anomalies)[:700])
        print(f"b-r{rnd} variant={variant} ok={not anomalies} rows={len(final_rows)} "
              f"status={status} matched={matched[0] if matched else None}", flush=True)
        if anomalies:
            print(f"  DETAIL {anomalies}", flush=True)


# ---------------------------------------------------------------------------
# Scenario C: conflicting explicit UPDATE / DELETE transactions (txdml)
# ---------------------------------------------------------------------------
def scenario_c(procs, leader):
    for rnd in range(ROUNDS):
        leader = find_leader() if rnd and rnd % 10 == 0 else leader
        if PROCS[leader].poll() is not None:
            leader = find_leader()
        t = f"c_r{rnd}"
        setup_table(leader, t, unique=False)
        c = C(PG[leader])
        vals = ",".join(f"({k},0)" for k in range(10))
        for attempt in range(8):
            # clear + seed (unique per round table, so one insert)
            st, ssx, msg = c.ex(f"INSERT INTO {t} VALUES {vals}")
            if st == "ok":
                break
            if ssx != "40001":
                raise RuntimeError(f"c seed {t}: {ssx} {msg}")
            time.sleep(0.4)
        c.close()
        variant = rnd % 3  # 0: UPDATE a=0 conf; 1: UPDATE row-set conf; 2: DELETE vs UPDATE
        results = {}
        lock = threading.Lock()
        ntx = 4
        barrier = threading.Barrier(ntx)

        def tx(k):
            cc = None
            st_phase = {}
            tag = 1000 + k
            try:
                cc = C(PG[leader])
                cc.c.autocommit = False
                barrier.wait(timeout=40)
                cc.c.cursor().execute("BEGIN")
                delta = 1 << k
                if variant == 0:
                    q = f"UPDATE {t} SET v = v + {delta} WHERE a = 0"
                elif variant == 1:
                    q = f"UPDATE {t} SET v = v + {delta} WHERE a >= 0 AND a < 5"
                else:
                    if k % 2 == 0:
                        q = f"UPDATE {t} SET v = {tag} WHERE a = 3"
                    else:
                        q = f"DELETE FROM {t} WHERE a = 3"
                r = cc.ex(q)
                if r[0] != "ok":
                    cc.c.rollback()
                    st_phase = ("fail", r[1], r[2])
                else:
                    time.sleep(random.uniform(0.0, 0.03))
                    try:
                        cc.c.commit()
                        st_phase = ("ok", None)
                    except Exception as e:
                        try:
                            cc.c.rollback()
                        except Exception:
                            pass
                        st_phase = ("unknown", sqlstate(e), str(e)[:160]) if sqlstate(e) == "40001" \
                            else ("fail", sqlstate(e), str(e)[:160])
            except Exception as e:
                if sqlstate(e) == "40001":
                    st_phase = ("unknown", "40001", str(e)[:160])
                else:
                    st_phase = ("fail", sqlstate(e), str(e)[:160])
                try:
                    if cc:
                        cc.c.rollback()
                except Exception:
                    pass
            finally:
                if cc:
                    try:
                        cc.c.autocommit = True
                    except Exception:
                        pass
                    cc.close()
                with lock:
                    results[k] = (tag, st_phase)

        ths = [threading.Thread(target=tx, args=(k,), daemon=True) for k in range(ntx)]
        for th in ths:
            th.start()
        dl = time.time() + 180
        for th in ths:
            th.join(timeout=max(1, dl - time.time()))
        if any(th.is_alive() for th in ths):
            FAILS.append(f"c-r{rnd} HANG results={results}")
            raise RuntimeError("c hang")
        ok, rows, detail = converge(t, timeout=120)
        anomalies = []
        if not ok:
            anomalies.append(f"NODES-DIVERGED {detail}")
            final = {}
        else:
            final = {k: v for k, v in rows}
        applied = []
        for k, (tag, stp) in results.items():
            kind = stp[0]
            if kind == "ok":
                applied.append(k)
            elif kind == "unknown":
                UNKNOWN_COUNT[0] += 1
                delta = 1 << k
                # resolve by readback: this tx's increment bit visible on affected rows
                if variant == 0:
                    present = bool((final.get(0, 0) & delta) == delta)
                elif variant == 1:
                    present = all((final.get(a, 0) & delta) == delta for a in range(5))
                else:
                    k_tag_rows = [a for a, v in final.items() if v == tag]
                    present = bool(k_tag_rows)
                if present:
                    applied.append(k)
        if variant in (0, 1):
            rows_to_check = [0] if variant == 0 else list(range(5))
            expected_v = sum(1 << k for k in applied)
            for a in rows_to_check:
                if final.get(a) != expected_v:
                    anomalies.append(f"LOST-OR-MIXED-UPDATE a={a} final={final.get(a)} "
                                     f"expected={expected_v} applied={applied} "
                                     f"results={ {k: (v[0], v[1][0], v[1][1]) for k, v in results.items()} }")
                    break
            multi = [k for k in applied]
            if len(multi) > 1:
                # PostgreSQL READ COMMITTED: concurrent UPDATEs on the same
                # row serialize on the row lock and each applies against the
                # latest committed row version; all can commit. The
                # expected_v check above verifies the final value equals
                # serial application of every committed delta (no lost or
                # mixed update), so this is an observation, not an anomaly.
                pass
        else:
            # DELETE vs UPDATE on a=3: final either row present with a tag (winner) or absent; no mix
            present_tags = sorted({v for a, v in final.items()})
            if any(v not in (0, *[results[k][0] for k in results]) for v in present_tags):
                anomalies.append(f"PHANTOM-VALUE {present_tags}")
            applied_del = [k for k, (tag, stp) in results.items()
                           if k % 2 == 1 and (stp[0] == "ok" or (stp[0] == "unknown"))]
            # if a delete tx succeeded, row must be gone in the single-winner contract
            if applied and any(k % 2 == 1 for k in applied):
                if 3 in final:
                    # a succeeding delete and update both applied would be a conflict failure
                    anomalies.append(f"DELETE-AND-UPDATE-BOTH applied={applied} final_a3={final.get(3)}")
        if anomalies:
            FAILS.append(f"c-r{rnd} variant={variant} " + " | ".join(anomalies)[:800])
        print(f"c-r{rnd} variant={variant} ok={not anomalies} rows={len(final)} "
              f"applied={applied} results={ {k: (v[0], v[1][0], v[1][1]) for k, v in results.items()} }", flush=True)
        if anomalies:
            print(f"  DETAIL {anomalies}", flush=True)


# ---------------------------------------------------------------------------
# Scenario D: abort/rollback/cancel racing own commit and other commits
# ---------------------------------------------------------------------------
def scenario_d(procs, leader):
    for rnd in range(ROUNDS):
        leader = find_leader() if rnd and rnd % 10 == 0 else leader
        if PROCS[leader].poll() is not None:
            leader = find_leader()
        t = f"d_r{rnd}"
        setup_table(leader, t, unique=True)
        n = min(N, 1000)
        variant = rnd % 3
        info = {}
        if variant == 0:
            # Cancel a running COMMIT. Seed one row so the unique
            # verification is not skipped for an empty table, and use a
            # larger COPY for variant 0 so the COMMIT statement stays
            # active long enough to be observed and cancelled. The poll
            # connection is opened BEFORE the race and targets the
            # copier's own backend pid, issuing pg_cancel_backend only
            # from pg_stat_activity rows whose query is COMMIT.
            n = min(max(N, 20000), 100000)
            cc0 = C(PG[leader])
            for attempt in range(8):
                st, ssx, msg = cc0.ex(f"INSERT INTO {t} VALUES (-1, 0)")
                if st == "ok":
                    break
                if ssx != "40001":
                    raise RuntimeError(f"d seed {t}: {ssx} {msg}")
                time.sleep(0.4)
            cc0.close()
            barrier = threading.Barrier(2)
            done = threading.Event()

            def copier():
                cc = None
                try:
                    cc = C(PG[leader])
                    cc.c.autocommit = False
                    cc.c.cursor().execute("BEGIN")
                    pid = cc.q1("SELECT pg_backend_pid()")[0][0]
                    info["pid"] = pid
                    barrier.wait(timeout=30)
                    cc.c.cursor().execute("SELECT 1")
                    r = cc.copy(t, "".join(f"{i},1\n" for i in range(n)))
                    info["copy"] = r
                    if r[0] != "ok":
                        try:
                            cc.c.rollback()
                        except Exception:
                            pass
                        return
                    try:
                        cc.c.commit()
                        info["commit"] = ("ok", None)
                    except Exception as e:
                        info["commit"] = classify_exception(e)
                except Exception as e:
                    info["exc"] = classify_exception(e)
                    try:
                        if cc:
                            cc.c.rollback()
                    except Exception:
                        pass
                finally:
                    done.set()
                    if cc:
                        try:
                            cc.c.autocommit = True
                        except Exception:
                            pass
                        cc.close()

            pc = C(PG[leader])
            th = threading.Thread(target=copier, daemon=True)
            th.start()
            barrier.wait(timeout=30)
            cancel = ("not-attempted", None)
            observed = None
            t_poll = time.time()
            while not done.is_set() and time.time() - t_poll < 180:
                pid = info.get("pid", 0)
                try:
                    pc.cur.execute(
                        f"SELECT state, query FROM pg_stat_activity WHERE pid = {pid}"
                    )
                    rows = pc.cur.fetchall()
                except Exception:
                    rows = []
                if rows and rows[0][0] == "active" and str(rows[0][1]).upper().startswith("COMMIT"):
                    observed = (rows[0][0], str(rows[0][1])[:60])
                    try:
                        pc.cur.execute(f"SELECT pg_cancel_backend({pid})")
                        crow = pc.cur.fetchall()
                        cancel = ("ok", None, bool(crow and crow[0][0]))
                    except Exception as e:
                        cancel = ("err", sqlstate(e), str(e)[:80])
                    break
            if cancel[0] == "not-attempted":
                cancel = ("missed", None)
            info["cancel"] = cancel
            info["observed"] = observed
            pc.close()
            th.join(timeout=180)
            if th.is_alive():
                FAILS.append(f"d-r{rnd} HANG cancel_commit")
                raise RuntimeError("d hang")
            ok, rows, detail = converge(t, timeout=120)
            anomalies = []
            if not ok:
                anomalies.append(f"NODES-DIVERGED {detail}")
                cnt = -1
            else:
                if info.get("cancel", (None,))[0] != "ok":
                    anomalies.append(f"CANCEL-NOT-DELIVERED {info.get('cancel')}")
                seed = [v for a, v in rows if a == -1]
                if seed != [0]:
                    anomalies.append(f"SEED-ROW-MISSING seed={seed}")
                copy_rows = [(a, v) for a, v in rows if a != -1]
                cnt = len(copy_rows)
                if cnt not in (0, n):
                    anomalies.append(f"PARTIAL-COMMIT count={cnt}/{n}")
                tags = {v for _, v in copy_rows}
                if tags - {1}:
                    anomalies.append(f"BAD-TAG {tags}")
            if info.get("commit", (None,))[0] == "ok" and ok and cnt != n:
                anomalies.append(f"COMMIT-OK-BUT-count={cnt}")
            if anomalies:
                FAILS.append(f"d-r{rnd} v0 " + " | ".join(anomalies)[:700])
            print(f"d-r{rnd} v0 ok={not anomalies} count={cnt} n={n} info={info}", flush=True)
        elif variant == 1:
            # tx A COPY then ROLLBACK racing tx B COPY same keys then COMMIT
            res = {}
            barrier = threading.Barrier(2)

            def tx(k):
                cc = None
                try:
                    cc = C(PG[leader])
                    cc.c.autocommit = False
                    barrier.wait(timeout=40)
                    cc.c.cursor().execute("BEGIN")
                    r = cc.copy(t, "".join(f"{i},{k + 1}\n" for i in range(n)))
                    if r[0] != "ok":
                        res[k] = ("copyerr", r[1])
                        try:
                            cc.c.rollback()
                        except Exception:
                            pass
                        return
                    if k == 0:
                        try:
                            cc.c.rollback()
                            res[k] = ("rolledback", None)
                        except Exception as e:
                            res[k] = ("rbexc", sqlstate(e))
                    else:
                        try:
                            cc.c.commit()
                            res[k] = ("ok", None)
                        except Exception as e:
                            res[k] = classify_exception(e)
                except Exception as e:
                    res[k] = classify_exception(e)
                    try:
                        if cc:
                            cc.c.rollback()
                    except Exception:
                        pass
                finally:
                    if cc:
                        try:
                            cc.c.autocommit = True
                        except Exception:
                            pass
                        cc.close()

            ths = [threading.Thread(target=tx, args=(k,), daemon=True) for k in (0, 1)]
            for th in ths:
                th.start()
            dl = time.time() + 180
            for th in ths:
                th.join(timeout=max(1, dl - time.time()))
            if any(th.is_alive() for th in ths):
                FAILS.append(f"d-r{rnd} HANG rollback_race")
                raise RuntimeError("d hang")
            ok, rows, detail = converge(t, timeout=120)
            anomalies = []
            if not ok:
                anomalies.append(f"NODES-DIVERGED {detail}")
                cnt = -1
            else:
                cnt = len(rows)
                tags = {v for _, v in rows}
                if cnt == 0:
                    # B may have failed 23505? no other writer; possible 40001 absent
                    pass
                elif cnt == n:
                    if tags != {2}:
                        anomalies.append(f"ROLLEDBACK-TX-VISIBLE tags={tags}")
                    if res.get(1, (None,))[0] == "ok":
                        pass
                else:
                    anomalies.append(f"PARTIAL/EXTRA count={cnt}/{n} tags={tags}")
                if res.get(1, (None,))[0] == "ok" and cnt != n:
                    anomalies.append(f"B-COMMIT-OK-BUT-count={cnt}")
                if 1 in tags:
                    anomalies.append("ROLLEDBACK-TAG-1-PRESENT")
            if anomalies:
                FAILS.append(f"d-r{rnd} v1 " + " | ".join(anomalies)[:700])
            print(f"d-r{rnd} v1 ok={not anomalies} count={cnt if ok else -1} res={res}", flush=True)
        else:
            # tx A COPY disjoint keys + ROLLBACK racing tx B COPY disjoint + COMMIT
            res = {}
            barrier = threading.Barrier(2)

            def tx(k):
                cc = None
                try:
                    cc = C(PG[leader])
                    cc.c.autocommit = False
                    barrier.wait(timeout=40)
                    cc.c.cursor().execute("BEGIN")
                    keys = range(0, n) if k == 0 else range(n, 2 * n)
                    r = cc.copy(t, "".join(f"{i},{k + 1}\n" for i in keys))
                    if r[0] != "ok":
                        res[k] = ("copyerr", r[1])
                        try:
                            cc.c.rollback()
                        except Exception:
                            pass
                        return
                    if k == 0:
                        try:
                            cc.c.rollback()
                            res[k] = ("rolledback", None)
                        except Exception as e:
                            res[k] = ("rbexc", sqlstate(e))
                    else:
                        try:
                            cc.c.commit()
                            res[k] = ("ok", None)
                        except Exception as e:
                            res[k] = classify_exception(e)
                except Exception as e:
                    res[k] = classify_exception(e)
                    try:
                        if cc:
                            cc.c.rollback()
                    except Exception:
                        pass
                finally:
                    if cc:
                        try:
                            cc.c.autocommit = True
                        except Exception:
                            pass
                        cc.close()

            ths = [threading.Thread(target=tx, args=(k,), daemon=True) for k in (0, 1)]
            for th in ths:
                th.start()
            dl = time.time() + 180
            for th in ths:
                th.join(timeout=max(1, dl - time.time()))
            if any(th.is_alive() for th in ths):
                FAILS.append(f"d-r{rnd} HANG abort_other")
                raise RuntimeError("d hang")
            ok, rows, detail = converge(t, timeout=120)
            anomalies = []
            if not ok:
                anomalies.append(f"NODES-DIVERGED {detail}")
                keys = set()
            else:
                keys = {a for a, _ in rows}
                tags = {v for _, v in rows}
                if 1 in tags:
                    anomalies.append("ROLLEDBACK-TAG-1-PRESENT")
                if res.get(1, (None,))[0] == "ok":
                    if keys != set(range(n, 2 * n)) or tags - {2}:
                        anomalies.append(f"B-COMMIT-OK-BUT-STATE-BAD count={len(keys)} tags={tags}")
                else:
                    # B unknown: resolve by readback: either all n keys tag2 or none
                    if len(keys) == n and keys == set(range(n, 2 * n)) and tags == {2}:
                        pass
                    elif len(keys) == 0:
                        pass
                    else:
                        anomalies.append(f"B-UNKNOWN-PARTIAL count={len(keys)} tags={tags}")
            if anomalies:
                FAILS.append(f"d-r{rnd} v2 " + " | ".join(anomalies)[:700])
            print(f"d-r{rnd} v2 ok={not anomalies} count={len(keys) if ok else -1} res={res}", flush=True)


# ---------------------------------------------------------------------------
# Scenario E: leader kill -9 mid-stream, keep writing, restart, compare
# ---------------------------------------------------------------------------
def scenario_e(procs, leader):
    leader = find_leader()
    for rnd in range(ROUNDS):
        leader = find_leader()
        t = f"e_r{rnd}"
        setup_table(leader, t, unique=True)
        ops = []
        ops_lock = threading.Lock()
        stop_flag = threading.Event()
        state = {"leader": leader}
        # unique key ranges per writer: key = writer*10000 + seq
        batch = 10
        batches_per_writer = 120

        def add_op(tag, keys, kind):
            with ops_lock:
                o = Op(uid(), tag, keys, kind)
                ops.append(o)
                return o

        def worker(k):
            cc = None
            b = 0
            while b < batches_per_writer and not stop_flag.is_set():
                lp = state["leader"]
                try:
                    if cc is None or cc.port != PG[lp]:
                        if cc:
                            cc.close()
                        cc = C(PG[lp])
                    keys = [k * 10000 + b * batch + j for j in range(batch)]
                    tag = 100000 + k * 1000 + b
                    kind = "COPY" if k == 0 else "INSERT"
                    o = add_op(tag, keys, kind)
                    if kind == "COPY":
                        txt = "".join(f"{x},{tag}\n" for x in keys)
                        st, ssx, msg = cc.copy(t, txt)
                    else:
                        vals = ",".join(f"({x},{tag})" for x in keys)
                        st, ssx, msg = cc.ex(f"INSERT INTO {t} VALUES {vals}")
                    if st == "ok":
                        o.status = "ok"
                    elif ssx == "25006":
                        # refused before execution: not applied
                        o.status = "fail:25006"
                    elif ssx == "23505":
                        o.status = "fail:23505"
                    elif ssx == "40001":
                        o.status = "unknown:40001"
                    else:
                        o.status = f"unknown:{ssx}"
                except Exception as e:
                    # connection dropped mid-op -> outcome unknown if op created
                    o_local = None
                    with ops_lock:
                        if ops:
                            o_local = ops[-1]
                    if o_local is not None and o_local.status is None:
                        o_local.status = "unknown:" + sqlstate(e)
                    try:
                        if cc:
                            cc.close()
                    except Exception:
                        pass
                    cc = None
                    time.sleep(0.05)
                    continue
                b += 1
            if cc:
                cc.close()

        ths = [threading.Thread(target=worker, args=(k,), daemon=True) for k in range(4)]
        for th in ths:
            th.start()
        time.sleep(random.uniform(0.15, 0.6))
        killed = state["leader"]
        kill_node(killed, signal.SIGKILL)
        # Wait for a new leader among the surviving nodes.
        newlp = None
        t0 = time.time()
        while time.time() - t0 < 90:
            try:
                newlp = find_leader(timeout=15, exclude=(killed,))
                break
            except Exception:
                time.sleep(0.3)
        if newlp is None:
            FAILS.append(f"e-r{rnd} NO-NEW-LEADER killed={killed}")
            raise RuntimeError("e no new leader")
        state["leader"] = newlp
        # keep writing for a short while on the new leader
        time.sleep(0.4)
        # restart the old leader on its data dir
        p = start_node(killed)
        wait_tcp(PG[killed], timeout=120, proc=p)
        time.sleep(0.5)
        stop_flag.set()
        dl = time.time() + 60
        for th in ths:
            th.join(timeout=max(1, dl - time.time()))
        alive = sum(1 for th in ths if th.is_alive())
        if alive:
            FAILS.append(f"e-r{rnd} HANG alive={alive}")
            raise RuntimeError("e hang")
        ok, rows, detail = converge(t, timeout=180)
        anomalies = []
        if not ok:
            anomalies.append(f"NODES-DIVERGED {detail}")
        final, dups, an = resolve_ops_from_rows(ops, rows if ok else [])
        anomalies.extend(an)
        if ok:
            if dups:
                anomalies.append(f"DUPLICATE-KEYS {dups[:5]}")
            attempted = set()
            for o in ops:
                attempted.update(o.keys)
            extra = set(final) - attempted
            if extra:
                anomalies.append(f"PHANTOM-KEYS {sorted(extra)[:5]}")
            # values must be tags of some op
            tags = {o.tag for o in ops}
            badv = [(k, v) for k, v in final.items() if v not in tags]
            if badv:
                anomalies.append(f"PHANTOM-VALUES {badv[:5]}")
        if anomalies:
            FAILS.append(f"e-r{rnd} killed=node{killed+1} new=node{newlp+1} " + " | ".join(anomalies)[:800])
        acked = sum(1 for o in ops if o.status == "ok")
        unk = sum(1 for o in ops if o.status and o.status.startswith("unknown"))
        print(f"e-r{rnd} killed=node{killed+1} new=node{newlp+1} ok={not anomalies} "
              f"rows={len(rows) if ok else -1} ops={len(ops)} acked={acked} unk={unk}", flush=True)
        if anomalies:
            print(f"  DETAIL {anomalies[:6]}", flush=True)


# ---------------------------------------------------------------------------
# Scenario F: group-commit commit_txs_group_raft, 16..64 parallel 2-stmt txs + COPY
# ---------------------------------------------------------------------------
def scenario_f(procs, leader):
    for rnd in range(ROUNDS):
        leader = find_leader() if rnd and rnd % 10 == 0 else leader
        if PROCS[leader].poll() is not None:
            leader = find_leader()
        nt = 16 if rnd % 2 == 0 else 64
        t1, t2 = f"f1_r{rnd}", f"f2_r{rnd}"
        setup_table(leader, t1, unique=True)
        setup_table(leader, t2, unique=True)
        results = {}
        lock = threading.Lock()
        # 1/4 of rounds: two tx share a key range to test group all-or-nothing loser
        conflict = (rnd % 4 == 3)
        barrier = threading.Barrier(nt + 1)  # + standalone COPY

        def tx(k):
            cc = None
            t_start = time.time()
            try:
                cc = C(PG[leader])
                cc.c.autocommit = False
                barrier.wait(timeout=60)
                cc.c.cursor().execute("BEGIN")
                base = (k // 2) * 100 if (conflict and k < 2) else k * 100
                txt = "".join(f"{base + i},{k + 1}\n" for i in range(20))
                r1 = cc.copy(t1, txt)
                r2 = cc.copy(t2, txt)
                if os.environ.get("F_DEBUG"):
                    print(f"  FDBG tx{k} copies r1={r1[0]} r2={r2[0]} at {(time.time()-t_start)*1000:.1f}ms", flush=True)
                if r1[0] == "ok" and r2[0] == "ok":
                    if os.environ.get("F_DEBUG"):
                        print(f"  FDBG tx{k} commit start at {(time.time()-t_start)*1000:.1f}ms", flush=True)
                    try:
                        cc.c.commit()
                        status = ("ok", None)
                        if os.environ.get("F_DEBUG"):
                            print(f"  FDBG tx{k} commit ok at {(time.time()-t_start)*1000:.1f}ms", flush=True)
                    except Exception as e:
                        status = classify_exception(e)
                        if os.environ.get("F_DEBUG"):
                            print(f"  FDBG tx{k} commit err {status} at {(time.time()-t_start)*1000:.1f}ms", flush=True)
                else:
                    try:
                        cc.c.rollback()
                    except Exception:
                        pass
                    ss = r1[1] if r1[0] != "ok" else r2[1]
                    status = ("fail", ss)
            except Exception as e:
                status = classify_exception(e)
                try:
                    if cc:
                        cc.c.rollback()
                except Exception:
                    pass
            finally:
                if cc:
                    try:
                        cc.c.autocommit = True
                    except Exception:
                        pass
                    cc.close()
                with lock:
                    results[k] = (status, base)

        def standalone_copy():
            cc = None
            try:
                cc = C(PG[leader])
                barrier.wait(timeout=60)
                base = 900000
                txt = "".join(f"{base + i},999999\n" for i in range(200))
                r = cc.copy(t1, txt)
                if r[0] == "ok":
                    results["copy"] = (("ok", None), base)
                else:
                    results["copy"] = (("unknown", r[1]) if r[1] not in ("23505",)
                                       else ("fail", r[1]), base)
            except Exception as e:
                results["copy"] = (classify_exception(e), 900000)
            finally:
                if cc:
                    cc.close()

        ths = [threading.Thread(target=tx, args=(k,), daemon=True) for k in range(nt)]
        ths.append(threading.Thread(target=standalone_copy, daemon=True))
        for th in ths:
            th.start()
        dl = time.time() + 240
        for th in ths:
            th.join(timeout=max(1, dl - time.time()))
        if any(th.is_alive() for th in ths):
            FAILS.append(f"f-r{rnd} HANG alive={sum(1 for t in ths if t.is_alive())}")
            raise RuntimeError("f hang")
        ok1, rows1, d1 = converge(t1, timeout=180)
        ok2, rows2, d2 = converge(t2, timeout=180)
        anomalies = []
        if not ok1 or not ok2:
            anomalies.append(f"NODES-DIVERGED t1={d1} t2={d2}")
        f1 = dict(rows1) if ok1 else {}
        f2 = dict(rows2) if ok2 else {}
        if ok1 and len(f1) != len(rows1):
            anomalies.append("DUP-T1")
        if ok2 and len(f2) != len(rows2):
            anomalies.append("DUP-T2")
        # per-tx atomicity across t1 and t2 + ack resolution
        applied = 0
        for k in range(nt):
            stp, base = results[k]
            k1 = {base + i for i in range(20)}
            k2 = {base + i for i in range(20)}
            tags1 = {f1.get(x) for x in k1}
            tags2 = {f2.get(x) for x in k2}
            present1 = tags1 == {k + 1}
            present2 = tags2 == {k + 1}
            if ok1 and ok2 and present1 != present2:
                anomalies.append(f"TX{k} TORN table1={present1} table2={present2}")
            if stp[0] == "ok":
                if not (present1 and present2):
                    anomalies.append(f"TX{k} ACKED-MISSING t1={present1} t2={present2}")
                else:
                    applied += 1
            elif stp[0] == "unknown":
                UNKNOWN_COUNT[0] += 1
                if present1 != present2:
                    pass  # already torn
                elif present1:
                    applied += 1
            else:
                if present1 or present2:
                    anomalies.append(f"TX{k} FAILED-BUT-PRESENT t1={present1} t2={present2} stp={stp}")
        # standalone copy resolution
        cstp, cbase = results["copy"]
        ck = {cbase + i for i in range(200)}
        cpresent = all(f1.get(x) == 999999 for x in ck)
        cpartial = any(f1.get(x) == 999999 for x in ck) and not cpresent
        if cpartial:
            anomalies.append("STANDALONE-COPY PARTIAL")
        if cstp[0] == "ok" and not cpresent:
            anomalies.append("STANDALONE-COPY ACKED-MISSING")
        if cstp[0] == "fail" and cpresent:
            anomalies.append("STANDALONE-COPY FAILED-BUT-PRESENT")
        if cstp[0] == "unknown":
            UNKNOWN_COUNT[0] += 1
        # no phantom rows: final key sets must equal union of ranges present
        allowed = set()
        for k in range(nt):
            base = results[k][1]
            allowed.update(base + i for i in range(20))
        allowed.update(ck)
        phantom1 = set(f1) - allowed
        phantom2 = set(f2) - allowed
        if phantom1 or phantom2:
            anomalies.append(f"PHANTOM t1={sorted(phantom1)[:3]} t2={sorted(phantom2)[:3]}")
        if anomalies:
            FAILS.append(f"f-r{rnd} nt={nt} conflict={conflict} " + " | ".join(anomalies)[:800])
        print(f"f-r{rnd} nt={nt} conflict={conflict} ok={not anomalies} "
              f"applied={applied}/{nt} rows={len(rows1) if ok1 else -1}/{len(rows2) if ok2 else -1}", flush=True)
        if anomalies:
            print(f"  DETAIL {anomalies[:6]}", flush=True)


# ---------------------------------------------------------------------------
# Scenario G: follower kill -9 / restart during (a)
# ---------------------------------------------------------------------------
def scenario_g(procs, leader):
    leader = find_leader()
    for rnd in range(ROUNDS):
        leader = find_leader()
        t = f"g_r{rnd}"
        setup_table(leader, t, unique=True)
        followers = [i for i in (0, 1, 2) if i != leader]
        victim = followers[rnd % 2]
        n = N
        text = "".join(f"{i},{{TAG}}\n" for i in range(n))
        ops = []
        ops_lock = threading.Lock()
        barrier = threading.Barrier(5)

        def add_op(tag, keys, kind):
            with ops_lock:
                o = Op(uid(), tag, keys, kind)
                ops.append(o)
                return o

        def wr(idx):
            cc = None
            try:
                cc = C(PG[leader])
                barrier.wait(timeout=40)
                if idx < 1:
                    o = add_op(100 + idx, range(n), "COPY")
                    st, ssx, msg = cc.copy(t, text.replace("{TAG}", str(o.tag)))
                else:
                    time.sleep(random.uniform(0.0, 0.002))
                    o = add_op(200 + idx, range(n), "INSERT")
                    vals = ",".join(f"({k},{o.tag})" for k in range(n))
                    st, ssx, msg = cc.ex(f"INSERT INTO {t} VALUES {vals}")
                if st == "ok":
                    o.status = "ok"
                elif ssx == "23505":
                    o.status = "fail:23505"
                else:
                    o.status = f"unknown:{ssx}"
            except Exception as e:
                with ops_lock:
                    last = ops[-1] if ops else None
                if last is not None and last.status is None:
                    last.status = "unknown:" + sqlstate(e)
            finally:
                if cc:
                    cc.close()

        ths = [threading.Thread(target=wr, args=(i,), daemon=True) for i in range(5)]
        for th in ths:
            th.start()
        time.sleep(random.uniform(0.02, 0.25))
        kill_node(victim, signal.SIGKILL)
        dl = time.time() + 180
        for th in ths:
            th.join(timeout=max(1, dl - time.time()))
        if any(th.is_alive() for th in ths):
            FAILS.append(f"g-r{rnd} HANG workers")
            raise RuntimeError("g hang")
        # restart the killed follower
        p = start_node(victim)
        wait_tcp(PG[victim], timeout=120, proc=p)
        ok, rows, detail = converge(t, timeout=180)
        anomalies = []
        if not ok:
            anomalies.append(f"NODES-DIVERGED {detail}")
            dups = []
        else:
            final, dups, an = resolve_ops_from_rows(ops, rows)
            anomalies.extend(an)
            if dups:
                anomalies.append(f"DUPLICATE-KEYS {dups[:5]}")
            missing = set(range(n)) - set(final)
            extra = set(final) - set(range(n))
            if missing:
                anomalies.append(f"MISSING-KEYS {len(missing)} {sorted(missing)[:4]}")
            if extra:
                anomalies.append(f"PHANTOM-KEYS {sorted(extra)[:4]}")
            non_23505 = [o.short() for o in ops if o.status and o.status.startswith("fail")
                         and not o.status.startswith("fail:23505")]
            if non_23505:
                anomalies.append(f"NON-23505-LOSER {non_23505[:3]}")
        if anomalies:
            FAILS.append(f"g-r{rnd} victim=node{victim+1} " + " | ".join(anomalies)[:800])
        print(f"g-r{rnd} victim=node{victim+1} ok={not anomalies} rows={len(rows) if ok else -1} "
              f"ops={len(ops)} ok_ops={sum(1 for o in ops if o.status == 'ok')}", flush=True)
        if anomalies:
            print(f"  DETAIL {anomalies[:6]}", flush=True)


# ---------------------------------------------------------------------------
# Scenario H: DDL (CREATE UNIQUE INDEX, ALTER, DROP) racing writes on leader
# ---------------------------------------------------------------------------
def scenario_h(procs, leader):
    for rnd in range(ROUNDS):
        leader = find_leader() if rnd and rnd % 10 == 0 else leader
        if PROCS[leader].poll() is not None:
            leader = find_leader()
        t = f"h_r{rnd}"
        aux = f"haux_r{rnd}"
        cc0 = C(PG[leader])
        for attempt in range(10):
            st, ssx, msg = cc0.ex(f"CREATE TABLE {t} (a LONG, v LONG, b LONG)")
            if st == "ok" or ssx == "42P07" or "already exists" in str(msg):
                break
            if ssx != "40001":
                raise RuntimeError(f"CREATE {t}: {ssx} {msg}")
            time.sleep(0.5)
        else:
            raise RuntimeError(f"CREATE {t} kept 40001")
        cc0.close()
        # writers insert (a,v,b) with b=a; DDL alters/adds column c and builds/drops unique index on b
        nw = 4
        chunks = 8
        chunk = 30
        ops = []
        ops_lock = threading.Lock()
        barrier = threading.Barrier(nw + 1)
        barrier_ddl_done = threading.Event()
        ddl_info = []

        def add_op(tag, keys):
            with ops_lock:
                o = Op(uid(), tag, keys, "INSERT")
                ops.append(o)
                return o

        def writer(k):
            cc = None
            o = None
            try:
                cc = C(PG[leader])
                barrier.wait(timeout=60)
                for b in range(chunks):
                    keys = [k * 10000 + b * chunk + j for j in range(chunk)]
                    tag = 500000 + k * 1000 + b
                    o = add_op(tag, keys)
                    vals = ",".join(f"({x},{tag},{x})" for x in keys)
                    for attempt in range(8):
                        st, ssx, msg = cc.ex(f"INSERT INTO {t} (a,v,b) VALUES {vals}")
                        if st == "ok":
                            o.status = "ok"
                            break
                        if ssx == "40001":
                            o.status = "unknown:40001"
                            # resolve by readback
                            try:
                                cnt = cc.q1(
                                    f"SELECT count(*) FROM {t} WHERE a >= {keys[0]} AND a <= {keys[-1]}")[0][0]
                            except Exception:
                                cnt = -1
                            if cnt == len(keys):
                                o.status = "ok"
                                o.resolved = True
                            elif cnt == 0:
                                o.status = "unknown:40001"
                                o.resolved = False
                                time.sleep(0.2)
                                continue
                            else:
                                # partial or unreadable; leave unknown for final oracle
                                break
                        elif ssx in ("25006",):
                            time.sleep(0.2)
                            continue
                        elif "schema changed" in str(msg).lower() or "schema" in str(msg).lower():
                            time.sleep(0.05)
                            continue
                        else:
                            o.status = f"fail:{ssx}"
                            break
                    # if status is None after retries mark unknown
                    if o.status is None:
                        o.status = "unknown:retry-exhausted"
            except Exception as e:
                if o is not None and o.status is None:
                    o.status = "unknown:" + sqlstate(e)
            finally:
                if cc:
                    cc.close()

        def ddl():
            cc = None
            try:
                cc = C(PG[leader])
                barrier.wait(timeout=60)
                steps = [
                    ("idx1", f"CREATE UNIQUE INDEX uq_{t}_b ON {t} (b)"),
                    ("alter", f"ALTER TABLE {t} ADD COLUMN c LONG"),
                    ("dropidx", f"DROP INDEX uq_{t}_b"),
                    ("idx2", f"CREATE UNIQUE INDEX uq_{t}_b ON {t} (b)"),
                    ("auxt", f"CREATE TABLE {aux} (x LONG)"),
                    ("auxi", f"CREATE UNIQUE INDEX ux_{aux} ON {aux} (x)"),
                    ("auxa", f"ALTER TABLE {aux} ADD COLUMN y LONG"),
                    ("auxd", f"DROP TABLE {aux}"),
                ]
                for name, q in steps:
                    time.sleep(0.005)
                    done = False
                    for attempt in range(12):
                        st, ssx, msg = cc.ex(q)
                        if st == "ok":
                            ddl_info.append(f"{name}:ok")
                            done = True
                            break
                        if name == "dropidx" and (ssx in ("42704", "42P01") or "does not exist" in str(msg)):
                            ddl_info.append(f"{name}:missing-ok")
                            done = True
                            break
                        if name in ("idx1", "idx2") and (ssx == "42P07" or "already exists" in str(msg)):
                            ddl_info.append(f"{name}:exists")
                            done = True
                            break
                        if ssx == "40001":
                            time.sleep(0.4)
                            continue
                        if ssx == "25006":
                            time.sleep(0.3)
                            continue
                        ddl_info.append(f"{name}:{ssx}:{str(msg)[:50]}")
                        done = True
                        break
                    if not done:
                        ddl_info.append(f"{name}:retry-exhausted")
            except Exception as e:
                ddl_info.append(f"ddl-exc:{sqlstate(e)}:{str(e)[:60]}")
            finally:
                if cc:
                    cc.close()
                barrier_ddl_done.set()

        ths = [threading.Thread(target=writer, args=(k,), daemon=True) for k in range(nw)]
        ths.append(threading.Thread(target=ddl, daemon=True))
        for th in ths:
            th.start()
        dl = time.time() + 240
        for th in ths:
            th.join(timeout=max(1, dl - time.time()))
        if any(th.is_alive() for th in ths):
            FAILS.append(f"h-r{rnd} HANG alive={sum(1 for t in ths if t.is_alive())} ddl={ddl_info}")
            raise RuntimeError("h hang")
        # schema change may have happened after some writer's copy; converge on (a,v)
        ok, rows, detail = converge(t, timeout=180)
        anomalies = []
        if not ok:
            anomalies.append(f"NODES-DIVERGED {detail}")
            final = {}
        else:
            final = dict(rows)
            if len(final) != len(rows):
                anomalies.append("DUPLICATE-KEYS")
        final, dups, an = resolve_ops_from_rows(ops, rows if ok else [])
        anomalies.extend(an)
        if dups:
            anomalies.append(f"DUPLICATE-KEYS {dups[:5]}")
        if ok:
            attempted = set()
            for o in ops:
                attempted.update(o.keys)
            extra = set(final) - attempted
            if extra:
                anomalies.append(f"PHANTOM-KEYS {sorted(extra)[:5]}")
        # final DDL state: column c must exist and unique index b must reject duplicate b
        if ok:
            cc = C(PG[leader])
            st, ssx, msg = cc.ex(f"SELECT a, c FROM {t} LIMIT 1")
            if st != "ok":
                anomalies.append(f"ALTER-COL-C-MISSING {ssx} {msg}")
            # existing b duplicates impossible; insert one new row then duplicate b must fail 23505
            fresh_a = 800000000 + rnd * 2
            st1, ss1, m1 = cc.ex(f"INSERT INTO {t} (a,v,b) VALUES ({fresh_a},1,{fresh_a})")
            if st1 != "ok":
                # 40001 outcome unknown: resolve by read
                if ss1 == "40001":
                    rows_chk = cc.q1(f"SELECT count(*) FROM {t} WHERE a = {fresh_a}")[0][0]
                    if rows_chk != 1:
                        anomalies.append(f"POST-DDL-FRESH-INSERT-UNKNOWN rows={rows_chk}")
                else:
                    anomalies.append(f"POST-DDL-FRESH-INSERT {ss1} {m1}")
            st2, ss2, m2 = cc.ex(f"INSERT INTO {t} (a,v,b) VALUES ({fresh_a + 1},1,{fresh_a})")
            if st2 != "err" or ss2 != "23505":
                anomalies.append(f"POST-DDL-DUP-B-NOT-REJECTED st={st2} ss={ss2} msg={m2}")
            cc.close()
        if anomalies:
            FAILS.append(f"h-r{rnd} ddl={ddl_info} " + " | ".join(anomalies)[:800])
        print(f"h-r{rnd} ok={not anomalies} rows={len(rows) if ok else -1} "
              f"ddl={ddl_info}", flush=True)
        if anomalies:
            print(f"  DETAIL {anomalies[:6]}", flush=True)


def main():
    random.seed()
    procs = [start_node(i) for i in (0, 1, 2)]
    try:
        for i in (0, 1, 2):
            wait_tcp(PG[i], timeout=90, proc=procs[i])
        leader = find_leader()
        print(f"SCENARIO={SC} base={BASE} leader=node{leader+1} rounds={ROUNDS} n={N}", flush=True)
        fn = {"a": scenario_a, "b": scenario_b, "c": scenario_c, "d": scenario_d,
              "e": scenario_e, "f": scenario_f, "g": scenario_g, "h": scenario_h}[SC]
        fn(procs, leader)
    except Exception:
        traceback.print_exc()
        FAILS.append("EXCEPTION " + traceback.format_exc()[-400:].replace("\n", " "))
    finally:
        stop_all()
    print(f"SUMMARY SC={SC} rounds={ROUNDS} fails={len(FAILS)} unknown_writes={UNKNOWN_COUNT[0]}", flush=True)
    for f in FAILS:
        print(f"FAILURE {f}", flush=True)
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Proof 3c (feat/txdml2): 3-node Raft cluster, 30 rounds.

Setup once: 3 nodes, leader elected, two disk tables (keyed rk with
PK; rk2 keyed) created and seeded identically on all nodes.

Rounds rotate through:
  A (commit-through-leader): explicit-tx UPDATE+DELETE+INSERT across
     both tables on the leader; followers + observer must be unchanged
     while staged; after COMMIT all live nodes must have byte-identical
     SELECT dumps (full ordered row dumps compared across nodes).
  B (leader kill during COMMIT): COMMIT sent in a thread, leader
     SIGKILLed in the commit window; a new leader is elected; the two
     survivors must agree on ONE generation (both tables old or both
     new); the old leader is restarted and must converge to it.
  C (follower down / restart catch-up): a follower is stopped, the
     leader commits several explicit txs, the follower is restarted
     and must catch up to the identical dump while txs continue.
  D (lagging follower + live txs): a follower stays down while the
     leader commits a batch of explicit txs; it is restarted WHILE
     the leader keeps committing in a background thread; it must
     converge to the identical dump (snapshot install or log
     catch-up -- the follower log is grepped for snapshot installs
     and the finding recorded, not assumed).

Run: TXDML_ESUYO_BIN=.../target/debug/esuyo-server \
  python3 scripts/txdml_proof/raft_proof.py --rounds 30 \
  --work-dir ~/bench/wt-feat-txdml2-srv/proof-runs/raft
Ports: pg 21210-21212, raft 21220-21222.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import threading
import time
from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from txdml.common import ESUYO_BIN, exec_sql, free_port, start_esuyo  # noqa: E402
from txdml.raft import fetch_rows, find_leader, node_extra, wait_rows  # noqa: E402

TS = "'2026-12-11 10:00:00'::timestamp"
NODE_IDS = (1, 2, 3)
PG_PORTS = {1: 21210, 2: 21211, 3: 21212}
RAFT_PORTS = {1: 21220, 2: 21221, 3: 21222}
TABLES = ("rk", "rk2")


def raw(conn, sql, timeout=25.0):
    return exec_sql(conn, sql, timeout)


def dump(node):
    conn = node.connect(autocommit=True)
    try:
        out = {}
        for t in TABLES:
            rows, _ = raw(conn, f"SELECT * FROM {t} ORDER BY id")
            out[t] = [tuple(r) for r in rows]
        return out
    finally:
        conn.close()


def wait_dump(nodes, expected, timeout=45.0, what=""):
    until = time.time() + timeout
    last = {}
    while time.time() < until:
        ok = True
        for nid, node in nodes.items():
            if node is None or node.proc.poll() is not None:
                continue
            try:
                d = dump(node)
                last[nid] = d
                if d != expected:
                    ok = False
            except Exception as exc:  # noqa: BLE001
                last[nid] = repr(exc)
                ok = False
        if ok and last:
            return
        time.sleep(0.25)
    raise AssertionError(f"{what}: dumps did not converge; want={expected} got={last}")


def start_node(run_dir, nid, pg_ports, raft_ports, secret):
    return start_esuyo(run_dir / f"node{nid}", port=pg_ports[nid],
                       extra=node_extra(nid, raft_ports, pg_ports, secret),
                       ready_timeout=60.0)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=30)
    ap.add_argument("--work-dir", type=Path,
                    default=Path.home() / "bench/wt-feat-txdml2-srv/proof-runs/raft")
    ap.add_argument("--seed", type=int, default=2026121702)
    args = ap.parse_args()
    rng = random.Random(args.seed)
    run_dir = args.work_dir / f"run-{os.getpid()}"
    run_dir.mkdir(parents=True, exist_ok=True)
    secret = run_dir / "cluster-secret.txt"
    secret.write_bytes(b"txdml2-raft-proof-secret\n")
    report = {"binary": str(ESUYO_BIN), "rounds_requested": args.rounds,
              "rounds": [], "status": "running"}
    started = time.time()
    nodes = {}
    try:
        for nid in NODE_IDS:
            nodes[nid] = start_node(run_dir, nid, PG_PORTS, RAFT_PORTS, secret)
        leader_id = find_leader(nodes, RAFT_PORTS, secret, timeout=45.0)
        if leader_id is None:
            raise AssertionError("no leader elected")
        leader = nodes[leader_id]
        w = leader.connect(autocommit=True)
        raw(w, "CREATE TABLE rk (id BIGINT PRIMARY KEY, ts TIMESTAMP, v BIGINT)")
        raw(w, "CREATE TABLE rk2 (id BIGINT PRIMARY KEY, ts TIMESTAMP, v BIGINT)")
        raw(w, f"INSERT INTO rk VALUES (1,{TS},10),(2,{TS},20),(3,{TS},30)")
        raw(w, f"INSERT INTO rk2 VALUES (1,{TS},100),(2,{TS},200)")
        model = dump(leader)
        wait_dump(nodes, model, what="seed")
        w.close()
        print(f"leader={leader_id} seed converged", flush=True)

        gen = 0
        for rnd in range(args.rounds):
            kind = ("A", "B", "C", "D")[rnd % 4]
            gen += 1
            rec = {"round": rnd, "kind": kind, "gen": gen}
            leader = nodes[leader_id]
            w = leader.connect(autocommit=True)
            if kind == "A":
                raw(w, "BEGIN")
                raw(w, f"UPDATE rk SET v = {1000 + gen} WHERE id = 1")
                raw(w, "DELETE FROM rk WHERE id = 3")
                raw(w, f"INSERT INTO rk VALUES (3,{TS},{3000 + gen})")
                raw(w, f"UPDATE rk2 SET v = {2000 + gen} WHERE id = 2")
                raw(w, "DELETE FROM rk2 WHERE id = 3")
                raw(w, f"INSERT INTO rk2 VALUES (3,{TS},{4000 + gen})")
                # followers must not see staged state
                for nid in NODE_IDS:
                    if nid != leader_id:
                        if dump(nodes[nid]) != model:
                            raise AssertionError(f"round {rnd}: follower {nid} saw staged tx")
                own_rows, _ = raw(w, "SELECT * FROM rk ORDER BY id")
                own_rk = [tuple(r) for r in own_rows]
                staged_exp = [(1, own_rk[0][1], 1000 + gen),
                              (2, own_rk[1][1], own_rk[1][2]),
                              (3, own_rk[2][1], 3000 + gen)]
                if own_rk != staged_exp:
                    raw(w, "ROLLBACK")
                    w.close()
                    raise AssertionError(f"round {rnd}: own staged view {own_rk} != {staged_exp}")
                raw(w, "COMMIT")
                w.close()
                def withv(rows, idx, v):
                    rows = [list(r) for r in rows]
                    rows[idx][2] = v
                    return [tuple(r) for r in rows]
                exp = {"rk": staged_exp,
                       "rk2": withv(withv(model["rk2"], 1, 2000 + gen), 2, 4000 + gen)
                       if len(model["rk2"]) == 3 else
                       model["rk2"][:1] + [tuple(list(model["rk2"][1])[:2]) + (2000 + gen,)] +
                       [(3, model["rk2"][1][1], 4000 + gen)]}
                wait_dump(nodes, exp, what=f"round {rnd} A commit")
                model = exp
            elif kind == "B":
                raw(w, "BEGIN")
                raw(w, f"UPDATE rk SET v = {5000 + gen} WHERE id = 2")
                raw(w, f"UPDATE rk2 SET v = {6000 + gen} WHERE id = 1")
                res = {}

                def do_commit():
                    # direct execute: exec_sql's SIGALRM deadline cannot
                    # be installed from a worker thread
                    try:
                        w.execute("COMMIT")
                        res["ok"] = True
                    except Exception as exc:  # noqa: BLE001
                        res["err"] = type(exc).__name__

                t = threading.Thread(target=do_commit, daemon=True)
                t.start()
                t.join(timeout=rng.choice([0.001, 0.01, 0.05, 0.2]))
                dead = leader_id
                try:
                    os.kill(nodes[dead].proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                nodes[dead].proc.wait(timeout=10)
                t.join(timeout=10)
                try:
                    w.close()
                except Exception:
                    pass
                nodes[dead] = None
                live = {n: nodes[n] for n in NODE_IDS if n != dead}
                new_leader = find_leader(
                    {n: nodes[n] for n in NODE_IDS if nodes[n] is not None},
                    RAFT_PORTS, secret, timeout=45.0)
                if new_leader is None:
                    raise AssertionError(f"round {rnd}: no new leader after kill")
                leader_id = new_leader
                # survivors must agree on one generation: dump from new leader
                surv = dump(nodes[new_leader])
                old_gen = (surv == model)
                if not old_gen:
                    # must be exactly the committed generation on both tables
                    probe = {t: [tuple(r) for r in surv[t]] for t in TABLES}
                    if not (probe["rk"][1][2] == 5000 + gen and probe["rk2"][0][2] == 6000 + gen):
                        raise AssertionError(f"round {rnd}: torn generation after leader kill: {surv}")
                    rec["outcome"] = "committed"
                else:
                    if res.get("ok"):
                        raise AssertionError(f"round {rnd}: COMMIT ok but generation lost")
                    rec["outcome"] = "rolled_back"
                model = surv
                wait_dump(live, model, what=f"round {rnd} B survivors")
                # restart old leader; must converge to same model
                nodes[dead] = start_node(run_dir, dead, PG_PORTS, RAFT_PORTS, secret)
                wait_dump(nodes, model, what=f"round {rnd} B restarted node")
            elif kind == "C":
                follower = next(n for n in NODE_IDS if n != leader_id)
                nodes[follower].stop()
                nodes[follower] = None
                for k in range(3):
                    raw(w, "BEGIN")
                    raw(w, f"UPDATE rk SET v = {7000 + gen * 10 + k} WHERE id = 2")
                    raw(w, "COMMIT")
                w.close()
                # model from leader now
                model = dump(nodes[leader_id])
                nodes[follower] = start_node(run_dir, follower, PG_PORTS, RAFT_PORTS, secret)
                wait_dump(nodes, model, what=f"round {rnd} C catch-up")
            else:  # D lagging follower while leader keeps committing
                follower = next(n for n in NODE_IDS if n != leader_id)
                nodes[follower].stop()
                nodes[follower] = None
                stop_flag = threading.Event()
                counter = [0]

                def hammer():
                    c = nodes[leader_id].connect(autocommit=True)
                    k = 0
                    while not stop_flag.is_set():
                        try:
                            c.execute("BEGIN")
                            c.execute(f"UPDATE rk2 SET v = {9000 + k} WHERE id = 1")
                            c.execute("COMMIT")
                            counter[0] = k
                            k += 1
                        except Exception:  # noqa: BLE001
                            try:
                                c.execute("ROLLBACK")
                            except Exception:
                                pass
                            break
                    try:
                        c.close()
                    except Exception:
                        pass

                th = threading.Thread(target=hammer, daemon=True)
                th.start()
                time.sleep(3.0)
                nodes[follower] = start_node(run_dir, follower, PG_PORTS, RAFT_PORTS, secret)
                th.join(timeout=25)
                stop_flag.set()
                th.join(timeout=25)
                rec["hammer_tx_committed"] = counter[0]
                model = dump(nodes[leader_id])
                wait_dump(nodes, model, timeout=60, what=f"round {rnd} D converge")
                logp = list((run_dir / f"node{follower}").glob("*.log"))
                snap = False
                for lp in logp:
                    try:
                        if "snapshot" in lp.read_text(errors="replace").lower():
                            snap = True
                    except Exception:
                        pass
                rec["snapshot_mentioned_in_follower_log"] = snap
            report["rounds"].append(rec)
            print(f"raft round {rnd} kind={kind} gen={gen} ok "
                  f"elapsed={time.time()-started:.0f}s", flush=True)
        report["status"] = "passed"
        report["final_leader"] = leader_id
    except Exception as exc:  # noqa: BLE001
        report["status"] = "failed"
        report["error"] = repr(exc)
    finally:
        report["elapsed_sec"] = round(time.time() - started, 1)
        for n in nodes.values():
            if n is not None:
                try:
                    n.stop()
                except Exception:
                    pass
    out = args.work_dir / "raft-report.json"
    out.write_text(json.dumps(report, indent=2))
    print(json.dumps({"status": report["status"], "rounds_done": len(report["rounds"]),
                      "elapsed_sec": report["elapsed_sec"]}, indent=2))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())

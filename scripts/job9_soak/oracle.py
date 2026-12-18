#!/usr/bin/env python3
"""Soak2 Jepsen-style model oracle (pure stdlib, no psycopg).

Every client operation outcome is classified by the harness BEFORE the
check runs:

  acked        {id: (qty, amt)}   a commit/response was received: the row
                                   MUST be present exactly once with these
                                   values.
  acked_deleted set(id)           a DELETE was acked: the row MUST be absent.
  groups       list of dicts      an atomic multi-row statement (multi-row
                                   INSERT, COPY, explicit COMMIT, ...) whose
                                   outcome is INDETERMINATE (timeout, reset,
                                   leader change mid-commit, 40001, ...):
                                   either ALL of its ids are present with the
                                   recorded values or NONE are. A split group
                                   is a hard finding (partial effect).
                                   {"ids": [...], "values": {id: (q, a)},
                                    "update": {id: (old, new)} or None}
                                   "update" is an existing acked row the
                                   transaction also rewrote: if the group
                                   landed it must hold `new`, else `old`.
  ind_insert   {id: (qty, amt)}   single-statement inserts / executemany
                                   rows with indeterminate outcome: may be
                                   present (with these values) or absent.
  ind_delete   {id: (qty, amt)}   DELETE with indeterminate outcome: may be
                                   present (old values) or absent.
  ind_update   {id: (old, new)}   UPDATE with indeterminate outcome: MUST be
                                   present with old or new values.
  never        set(id)            definite failures (error before any effect,
                                   acked ROLLBACK): MUST be absent.

compare() returns (findings, observed, n_examined):
  findings   list of strings, one per violation (empty == clean)
  observed   per-id resolution the harness may use to PROMOTE indeterminate
             state after a quiesced check ("landed"/"absent"/"old"/"new")
  n_examined number of ids/rows the oracle actually looked at

A row present in the table but in NO category is a PHANTOM finding.
Duplicates in the fetched row list are DUPLICATE findings.
"""


def compare(state, rows_list):
    acked = state.get("acked", {})
    acked_deleted = state.get("acked_deleted", set())
    groups = state.get("groups", [])
    ind_insert = state.get("ind_insert", {})
    ind_delete = state.get("ind_delete", {})
    ind_update = state.get("ind_update", {})
    never = state.get("never", set())

    findings = []
    observed = {}

    # --- duplicates / present map (first occurrence wins for value checks)
    present = {}
    for rid, q, a in rows_list:
        rid = int(rid)
        if rid in present:
            findings.append(f"DUPLICATE id={rid} appears more than once")
            continue
        present[rid] = (int(q), int(a))

    known = set(acked) | set(acked_deleted) | set(ind_insert) | set(ind_delete) \
        | set(ind_update) | set(never)
    group_update_ids = set()
    for g in groups:
        known.update(int(i) for i in g["ids"])
        if g.get("update"):
            group_update_ids.update(int(i) for i in g["update"])
    known |= group_update_ids

    n = 0
    # --- acked rows: present exactly once (dup done above), right values
    for rid, exp in acked.items():
        if rid in group_update_ids:
            continue  # checked through its group below
        n += 1
        if rid not in present:
            findings.append(f"LOST acked id={rid} expected={exp} is absent")
            observed[rid] = "lost"
        elif present[rid] != tuple(exp):
            findings.append(f"WRONG acked id={rid} expected={tuple(exp)} got={present[rid]}")
            observed[rid] = "wrong"
        else:
            observed[rid] = "acked"

    # --- acked deletes / definitively-never rows: must be absent
    for rid in sorted(acked_deleted | never):
        n += 1
        if rid in present:
            kind = "resurrected" if rid in acked_deleted else "never-landed"
            findings.append(f"{kind} id={rid} present={present[rid]} but must be absent")
            observed[rid] = "present-bad"
        else:
            observed[rid] = "absent-ok"

    # --- indeterminate atomic groups: all or nothing
    for gi, g in enumerate(groups):
        ids = [int(i) for i in g["ids"]]
        vals = {int(k): tuple(v) for k, v in g["values"].items()}
        upd = {int(k): (tuple(v[0]), tuple(v[1])) for k, v in (g.get("update") or {}).items()}
        landed = [i for i in ids if i in present]
        n += len(ids) + len(upd)
        if len(landed) == len(ids):
            outcome = "landed"
            if g.get("rollback_only"):
                findings.append(f"ROLLBACK-LANDED group{gi} ids={ids} present after acked ROLLBACK path")
            for i in ids:
                if present[i] != vals[i]:
                    findings.append(f"WRONG group{gi} id={i} expected={vals[i]} got={present[i]}")
        elif not landed:
            outcome = "absent"
        else:
            outcome = "split"
            findings.append(f"SPLIT group{gi} ids={ids} present={landed} (partial effect)")
        for i in ids:
            observed[i] = outcome
        for uid, (old, new) in upd.items():
            want = new if outcome == "landed" else old
            if uid not in present:
                findings.append(f"LOST group{gi} update-target id={uid} is absent")
                observed[uid] = "lost"
            elif present[uid] != want:
                findings.append(
                    f"WRONG group{gi} update-target id={uid} expected={want} got={present[uid]}")
                observed[uid] = "wrong"
            else:
                observed[uid] = outcome

    # --- indeterminate single inserts: either, values checked if present
    for rid, exp in ind_insert.items():
        n += 1
        if rid not in present:
            observed[rid] = "absent"
        elif present[rid] != tuple(exp):
            findings.append(f"WRONG ind-insert id={rid} expected={tuple(exp)} got={present[rid]}")
            observed[rid] = "wrong"
        else:
            observed[rid] = "landed"

    # --- indeterminate deletes: present(old) or absent
    for rid, exp in ind_delete.items():
        n += 1
        if rid not in present:
            observed[rid] = "absent"
        elif present[rid] != tuple(exp):
            findings.append(f"WRONG ind-delete id={rid} expected={tuple(exp)} got={present[rid]}")
            observed[rid] = "wrong"
        else:
            observed[rid] = "landed"

    # --- indeterminate updates: must be present, old or new
    for rid, (old, new) in ind_update.items():
        n += 1
        if rid not in present:
            findings.append(f"LOST ind-update id={rid} is absent")
            observed[rid] = "lost"
        elif present[rid] == tuple(old):
            observed[rid] = "old"
        elif present[rid] == tuple(new):
            observed[rid] = "new"
        else:
            findings.append(f"WRONG ind-update id={rid} old={tuple(old)} new={tuple(new)} got={present[rid]}")
            observed[rid] = "wrong"

    # --- phantoms: present but never allocated/classified
    for rid in sorted(set(present) - known):
        n += 1
        findings.append(f"PHANTOM id={rid} present={present[rid]} was never acked or indeterminate")
        observed[rid] = "phantom"

    n += len(present)
    return findings, observed, n

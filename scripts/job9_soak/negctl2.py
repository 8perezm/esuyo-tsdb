#!/usr/bin/env python3
"""Negative/positive controls for the soak2 oracle. Pure stdlib.

Each case prints the number of ids/rows actually examined (N). The oracle
MUST stay silent on the clean cases and MUST detect every injected fault.
Exit 0 iff every expectation holds.
"""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from oracle import compare  # noqa: E402

FAILURES = []


def run(name, state, rows, expect_findings):
    findings, observed, n = compare(state, rows)
    ok = (len(findings) == len(expect_findings)) and all(
        e in f for e, f in zip(expect_findings, findings))
    status = "PASS" if ok else "FAIL"
    print(f"[{status}] {name}: N={n} findings={len(findings)} expect={len(expect_findings)}")
    for f in findings:
        print(f"    {f}")
    if not ok:
        FAILURES.append(name)
    return findings, observed


base_rows = [(1, 10, 100), (2, 20, 200), (3, 30, 300), (4, 40, 400), (5, 50, 500)]
base_state = {
    "acked": {1: (10, 100), 2: (20, 200), 3: (30, 300)},
    "acked_deleted": {9},
    "never": {8},
    "ind_insert": {4: (40, 400)},
    "ind_delete": {5: (50, 500)},
    "ind_update": {6: ((60, 600), (66, 660))},
    "groups": [
        {"ids": [7, 11, 12], "values": {7: (70, 700), 11: (110, 1100), 12: (120, 1200)},
         "update": {3: ((30, 300), (31, 310))}},
    ],
}
# Clean world: group landed (7,11,12 present, target 3 updated), ind_insert
# landed (4), ind_delete still present (5), ind_update took new values (6).
# NOTE: id 3 lives in the group update, so it is not compared via "acked".
clean_state = dict(base_state)
clean_state["acked"] = {1: (10, 100), 2: (20, 200), 6: (66, 660)}
del clean_state["ind_update"]
clean_rows = [(1, 10, 100), (2, 20, 200), (3, 31, 310), (4, 40, 400), (5, 50, 500),
              (6, 66, 660), (7, 70, 700), (11, 110, 1100), (12, 120, 1200)]

run("positive-control clean (group landed)", clean_state, list(clean_rows), [])

clean_rows_absent = [(1, 10, 100), (2, 20, 200), (3, 30, 300), (6, 66, 660)]
run("positive-control clean (group absent, ind-insert absent, ind-delete applied)",
    clean_state, clean_rows_absent, [])

run("drop acked row", clean_state,
    [r for r in clean_rows if r[0] != 2], ["LOST acked id=2"])

run("duplicate row", clean_state, list(clean_rows) + [(2, 20, 200)], ["DUPLICATE id=2"])

run("split transaction (1 of 3)", clean_state,
    [(3, 30, 300) if r[0] == 3 else r for r in clean_rows if r[0] not in (11, 12)],
    ["SPLIT group0"])

run("wrong acked value", clean_state,
    [(1, 10, 100), (2, 999, 200)] + [r for r in clean_rows if r[0] not in (1, 2)],
    ["WRONG acked id=2"])

run("phantom row", clean_state, list(clean_rows) + [(424242, 1, 1)], ["PHANTOM id=424242"])

run("acked delete resurrected", clean_state, list(clean_rows) + [(9, 90, 900)],
    ["resurrected id=9"])

run("rolled-back row landed", clean_state, list(clean_rows) + [(8, 80, 800)],
    ["never-landed id=8"])

run("ind-update lost", base_state,
    [(1, 10, 100), (2, 20, 200), (3, 31, 310), (4, 40, 400), (5, 50, 500),
     (7, 70, 700), (11, 110, 1100), (12, 120, 1200)],
    ["LOST ind-update id=6"])

run("ind-insert wrong value", clean_state,
    [(4, 41, 400) if r[0] == 4 else r for r in clean_rows],
    ["WRONG ind-insert id=4"])

run("group landed but update-target kept old value", clean_state,
    [(3, 30, 300) if r[0] == 3 else r for r in clean_rows],
    ["WRONG group0 update-target id=3"])

rb_state = {
    "acked": {1: (10, 100)},
    "groups": [{"ids": [21, 22], "values": {21: (210, 2100), 22: (220, 2200)},
                "rollback_only": True}],
}
run("rollback-only group absent (clean)", rb_state, [(1, 10, 100)], [])
run("rollback-only group landed (must fail)", rb_state,
    [(1, 10, 100), (21, 210, 2100), (22, 220, 2200)], ["ROLLBACK-LANDED group0"])

if FAILURES:
    print(f"NEGCTL2 RESULT: FAIL ({len(FAILURES)} cases): {FAILURES}")
    sys.exit(1)
print("NEGCTL2 RESULT: PASS (oracle can fail; clean controls stay silent)")

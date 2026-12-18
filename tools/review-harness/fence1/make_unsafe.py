#!/usr/bin/env python3
"""Negative-control patcher: make a scratch copy's fenced node vote
for ANY candidate (return true at the top of fenced_may_vote).
Usage: make_unsafe.py <path-to-raft.rs>"""
import sys

p = sys.argv[1]
src = open(p).read()
anchor = "    let (Some(point), Some(last)) = (fence_point, candidate_last) else {"
assert anchor in src, "anchor not found"
src = src.replace(anchor, "    if true { return true; } // fence1 NEGCTL unsafe-vote-any\n" + anchor, 1)
open(p, "w").write(src)
print("patched unsafe vote-any into", p)

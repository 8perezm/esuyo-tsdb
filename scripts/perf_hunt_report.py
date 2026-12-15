#!/usr/bin/env python3
"""Render a before/after markdown table from two perf_hunt JSONL files.

Usage: perf_hunt_report.py before.jsonl after.jsonl > table.md
"""
import json
import sys


def load(path):
    out = {}
    for line in open(path):
        r = json.loads(line)
        out[r["name"]] = r
    return out


def main():
    before, after = load(sys.argv[1]), load(sys.argv[2])
    print("| # | Query | Before (s) | After (s) | Speedup | Digest |")
    print("|---|-------|-----------:|----------:|--------:|:------:|")
    tb = ta = 0.0
    bad = []
    for name in sorted(set(before) | set(after)):
        b, a = before.get(name), after.get(name)
        if not b or not a:
            continue
        bm, am = b.get("median"), a.get("median")
        if bm is None or am is None:
            continue
        tb += bm; ta += am
        match = "yes" if b.get("digest") == a.get("digest") else "NO"
        if match == "NO":
            bad.append(name)
        sp = f"{bm / am:.1f}x" if am else "inf"
        print(f"| {name} | {b['desc']} | {bm:g} | {am:g} | {sp} | {match} |")
    print()
    print(f"Total: before {tb:.2f} s, after {ta:.2f} s, "
          f"overall {tb / ta:.2f}x. Digest mismatches: {bad or 'none'}.")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Merge acceptance result JSONs/logs into merged.json + markdown table.

Stdlib only. Reads scripts/finance_accept/results/*.json plus harvested
timing logs (20M cold pass and 20M rows pass were cut by quiet's 600s
cap; their per-entry lines are complete for the cold pass).

Output: merged.json in the same dir, and a markdown table on stdout.
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
RES = HERE / "results"


def load(name):
    p = RES / name
    return json.loads(p.read_text()) if p.exists() else None


LOGRE = re.compile(r"^\s*(\S+)\s+(cold|warm|warm1|warm2)\s+([0-9.]+)s\s+rows=(\S+)")


def harvest_log(name, scale_key, out):
    p = RES / name
    if not p.exists():
        return
    for line in p.read_text().splitlines():
        m = LOGRE.match(line)
        if not m:
            continue
        eid, label, secs, _ = m.groups()
        norm = "cold" if label == "cold" else "warm"
        out.setdefault(eid, {}).setdefault(scale_key, {})[norm] = float(secs)


def main():
    small = load("results_small.json")
    merged = {}
    for e in small["entries"]:
        merged[e["id"]] = {
            "cat": e["cat"], "desc": e["desc"], "expect": e["expect"],
            "verdict": e["verdict"], "detail": e["detail"],
            "sql": e["sql"], "small_secs": e["secs"], "small_rows": e["rows"],
        }

    def add_timing(data, scale):
        if not data:
            return
        for e in data["entries"]:
            m = merged.setdefault(e["id"], {"cat": e["cat"], "desc": e["desc"]})
            t = m.setdefault(scale, {})
            for label, secs in e["times"].items():
                norm = "cold" if label == "cold" else "warm"
                if secs is not None:
                    t[norm] = secs
            if e.get("rows") is not None:
                m[scale + "_rows"] = e["rows"]
            if e.get("error"):
                m[scale + "_error"] = e["error"]
            if e.get("rss_mb"):
                m["rss_max_mb"] = max(m.get("rss_max_mb", 0), e["rss_mb"])

    add_timing(load("timing_1m_big.json"), "1m")
    add_timing(load("timing_1m_rows.json"), "1m")
    add_timing(load("timing_20m_warm.json"), "20m")
    for s in range(4):
        add_timing(load(f"timing_100m_s{s}_cold.json"), "100m")
        add_timing(load(f"timing_100m_s{s}_warm.json"), "100m")
    harvest_log("timing_20m_big.log", "20m", merged)
    harvest_log("timing_20m_rows.log", "20m", merged)

    pg = load("pg_subset.json")
    pgmap = {}
    if pg:
        for e in pg["entries"]:
            pgmap[e["id"]] = e

    out = RES / "merged.json"
    out.write_text(json.dumps({"entries": merged, "pg": pgmap}, indent=1))
    print(f"wrote {out} ({len(merged)} entries)", file=sys.stderr)

    def fmt(v):
        return "-" if v is None else (f"{v:.3f}" if v < 10 else f"{v:.1f}")

    print("| id | category | verdict | small s | 1M cold/warm s | "
          "20M cold/warm s | 100M cold/warm s | PG16 1M s |")
    print("|---|---|---|---|---|---|---|---|")
    for eid in sorted(merged):
        m = merged[eid]
        v = m.get("verdict", "?")
        def cell(scale):
            t = m.get(scale) or {}
            if not t:
                return "-"
            return f"{fmt(t.get('cold'))}/{fmt(t.get('warm'))}"
        pgt = pgmap.get(eid, {}).get("secs")
        print(f"| {eid} | {m.get('cat','')} | {v} | {fmt(m.get('small_secs'))} "
              f"| {cell('1m')} | {cell('20m')} | {cell('100m')} "
              f"| {fmt(pgt)} |")

    slow = [(eid, m["100m"].get("warm") or m["100m"].get("cold"))
            for eid, m in merged.items() if m.get("100m")]
    slow = [(e, t) for e, t in slow if t and t > 5]
    print("\n>5s at 100M (warm preferred):", file=sys.stderr)
    for e, t in sorted(slow, key=lambda x: -x[1]):
        print(f"  {e}: {t:.2f}s", file=sys.stderr)


if __name__ == "__main__":
    main()

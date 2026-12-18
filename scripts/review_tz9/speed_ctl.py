#!/usr/bin/env python3
"""Append ONLY the two main/main control runs for a workload whose full
9-run session hit the quiet 10-min cap. Usage: speed_ctl.py <workload>."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import speed
w = sys.argv[1]
fn, preload_n = speed.WORKLOADS[w]
for seq, label, binpath in [(7, "main", speed.MAIN), (8, "main", speed.MAIN)]:
    speed.timed_run(binpath, label, seq, w, fn, preload_n)
    print("CTL_DONE", w, seq, flush=True)

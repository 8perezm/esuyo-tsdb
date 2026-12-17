#!/bin/bash
cd "$HOME/bench"
export PYTHONPATH="$HOME/bench/pyclient"
timeout 900 python3 big_table_probe.py "$HOME/bench/lb-main-server" maincompare

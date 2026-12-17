#!/bin/bash
cd "$HOME/bench"
PYTHONPATH="$HOME/bench/pyclient" timeout 60 python3 pg_appname_probe.py

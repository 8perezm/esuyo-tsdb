#!/bin/bash
cd "$HOME/bench"
PYTHONPATH="$HOME/bench/pyclient" timeout 200 python3 startup_probe.py startup

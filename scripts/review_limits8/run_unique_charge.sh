#!/bin/bash
cd "$HOME/bench"
export PYTHONPATH="$HOME/bench/pyclient"
for port in 21300 21301; do
  label=fixed; [ "$port" = 21301 ] && label=main
  timeout 300 python3 unique_charge_probe.py "host=127.0.0.1 port=$port dbname=esuyo user=esuyo" "$label"
done

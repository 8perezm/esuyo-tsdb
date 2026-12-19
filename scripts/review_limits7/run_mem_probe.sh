#!/bin/bash
set -u
B=$HOME/bench
export PYTHONPATH="$B/pyclient"
for port in 21300 21301; do
  label=fixed; [ "$port" = 21301 ] && label=main
  echo "=== $label ($port) ==="
  timeout 900 python3 "$B/mem_probe.py" "host=127.0.0.1 port=$port dbname=esuyo user=esuyo" "$B/lb-mem-$label.txt"
  echo "rc=$?"
done

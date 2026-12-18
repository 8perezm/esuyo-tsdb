#!/bin/bash
cd "$HOME/bench"
export PYTHONPATH="$HOME/bench/pyclient"
timeout 600 python3 extended_probe.py 'host=127.0.0.1 port=21300 dbname=esuyo user=esuyo' > "$HOME/bench/lb-extended-fixed.txt" 2>&1
echo "rc=$?"
cat "$HOME/bench/lb-extended-fixed.txt"

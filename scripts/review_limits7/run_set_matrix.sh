#!/bin/bash
set -u
cd "$HOME/bench"
export PYTHONPATH="$HOME/bench/pyclient"
timeout 300 python3 set_matrix.py 'host=127.0.0.1 port=21300 dbname=esuyo user=esuyo' lb-set-fixed.jsonl fixed
timeout 300 python3 set_matrix.py 'host=127.0.0.1 port=21310 dbname=postgres user=esuyo' lb-set-pg.jsonl pg
timeout 120 python3 pg_settings_dump.py 'host=127.0.0.1 port=21310 dbname=postgres user=esuyo' lb-pg-settings.jsonl
wc -l lb-set-fixed.jsonl lb-set-pg.jsonl lb-pg-settings.jsonl

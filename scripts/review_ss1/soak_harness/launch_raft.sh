#!/bin/bash
# Launch the soak2 raft lane detached on dev-03 (own session, own PID).
cd "$HOME/bench/wt-fix-soak2" || exit 1
setsid nohup env PYTHONPATH="$HOME/bench/pyclient" python3 \
  src/scripts/job9_soak/soak2.py --lane raft \
  --work "$HOME/bench/wt-fix-soak2/run2-raft" \
  --bin /dev/shm/soak2-target/release/esuyo-server \
  --minutes 120 --check-every 900 --fault-every 1200 --power-at 6000 \
  --workers 3 > run2-raft.console 2>&1 < /dev/null &
echo RAFT_PID=$!
date -u +%FT%TZ

#!/bin/bash
# Generate a REAL power-loss-healed data dir (with .healproof marker) on the
# laptop by preserving the reconstructed node dirs of the durable harness.
set -u
BASE="$HOME/bench/wt-review-powerloss6"
cd "$BASE/src/scripts/review_durability" || exit 2
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export PYTHONPATH="$HOME/bench/pyclient"
export ESUYO_BIN=/dev/shm/pl6-rel-target/release/esuyo-server
cc -O2 -shared -fPIC -o shim.so shim.c -ldl || exit 3
python3 - <<'PY'
src = open('raft_powerloss.py').read()
old = '        shutil.rmtree(recon_base, ignore_errors=True)'
new = ('        shutil.copytree(recon_base, work / ("KEEP-recon" + str(ci) + "-p" + str(phase)),\n'
       '                       dirs_exist_ok=True)')
assert old in src, 'rmtree line not found'
open('raft_powerloss_keep.py', 'w').write(src.replace(old, new))
print('wrote raft_powerloss_keep.py')
PY
timeout 1800 python3 raft_powerloss_keep.py --shim ./shim.so \
  --work "$BASE/healgen" --seed 1234 --cuts 30 --inter-write-ms 100 \
  > "$BASE/healgen.log" 2>&1
echo "HARNESS_RC=$?"
echo "=== marker dirs ==="
find "$BASE/healgen" -name .healproof -type f | head -20
echo "=== summary ==="
grep -E "workload done|ack span|FAILURES:|oracle total" "$BASE/healgen.log" | tail -8

#!/bin/bash
# cargo-side public API / doctest / test-list / clippy proofs, split vs pristine.
set -uo pipefail
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
EV=~/bench/review-b0-evidence
SPL=~/bench/wt-review-b0-srv
PRI=~/bench/wt-review-b0-pristine2
runin() { # tree label args...
  dir="$1"; label="$2"; shift 2
  cd "$dir" || return 9
  flock -s -w 3600 ~/bench/bench.lock timeout 900 cargo "$@" > "$EV/$label.log" 2>&1
  rc=$?; echo "$label rc=$rc $(tail -1 "$EV/$label.log" | cut -c1-140)"
  echo "$rc" > "$EV/$label.rc"
}
runin "$SPL" split_doc doc --no-deps --document-private-items --all-features
cp "$SPL/target/doc/esuyo_tsdb/all.html" "$EV/split-all.html" 2>/dev/null
runin "$PRI" pristine_doc doc --no-deps --document-private-items --all-features
cp "$PRI/target/doc/esuyo_tsdb/all.html" "$EV/pristine-all.html" 2>/dev/null
runin "$SPL" split_list test --all-features -- --list
grep -E ': test$' "$EV/split_list.log" | sed 's/: test$//' | sort > "$EV/split-tests.txt"
runin "$PRI" pristine_list test --all-features -- --list
grep -E ': test$' "$EV/pristine_list.log" | sed 's/: test$//' | sort > "$EV/pristine-tests.txt"
runin "$SPL" split_doctest test --all-features --doc
runin "$SPL" split_clippy clippy --all-features --all-targets -- -D warnings
# public path extraction from all.html: every href="#..." anchor id
python3 - <<'PY'
import re, pathlib
ev = pathlib.Path.home()/ 'bench/review-b0-evidence'
for label in ('split','pristine'):
    p = ev/f'{label}-all.html'
    if not p.exists():
        (ev/f'{label}-paths.txt').write_text('MISSING\n'); continue
    txt = p.read_text(encoding='utf-8', errors='replace')
    ids = sorted(set(re.findall(r'id="([^"]+)"', txt)) | set(re.findall(r'href="#([^"]+)"', txt)))
    (ev/f'{label}-paths.txt').write_text('\n'.join(ids)+'\n')
    print(label, 'paths', len(ids))
PY
echo DOC_PROOFS_DONE

#!/bin/bash
timeout 540 bash -c 'while pgrep -f "cargo test --all-features --no-fail-fast" >/dev/null 2>&1; do sleep 20; done'
echo "=== TEST SUMMARY ==="
grep -E "test result:|failures:|FAILED|error\[" "$HOME/bench/wt-review-fuzz-sql2-srv/fulltest.out" 2>/dev/null | tail -40
echo "=== TAIL ==="
tail -20 "$HOME/bench/wt-review-fuzz-sql2-srv/fulltest.out" 2>/dev/null

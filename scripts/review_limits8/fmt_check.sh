#!/bin/bash
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
cd "$HOME/bench/wt-review-limits-batch-srv/src"
timeout 120 cargo fmt --check > "$HOME/bench/lb-fmt.log" 2>&1
echo "FMT_RC=$?"
head -30 "$HOME/bench/lb-fmt.log"

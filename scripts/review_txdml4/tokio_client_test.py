#!/usr/bin/env python3
"""Start esuyo and run the tokio-postgres client binary against it."""
import json
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from txdml.common import BENCH, start_esuyo  # noqa: E402

PORT = 21781
BIN = HERE / "tokio_client/target/debug/tokio-client"
wd = BENCH / "wt-review-txdml3-srv/tokio-client-run"
shutil.rmtree(wd, ignore_errors=True)
wd.mkdir(parents=True)
es = start_esuyo(wd, PORT, ready_timeout=90)
results = {}
try:
    p = subprocess.run([str(BIN), str(PORT)], capture_output=True, text=True, timeout=90)
    out = p.stdout + p.stderr
    print(out, flush=True)
    for line in out.splitlines():
        if line.startswith("CHECK|"):
            _, name, ok, detail = line.split("|", 3)
            results[f"tokio.{name}"] = {"pass": ok == "ok", "detail": detail}
finally:
    es.stop()
(HERE / "results").mkdir(exist_ok=True)
(HERE / "results/tokio-client.json").write_text(json.dumps({"results": results}, indent=2))
print("PASS_COUNT", sum(1 for v in results.values() if v["pass"]), "/", len(results), flush=True)

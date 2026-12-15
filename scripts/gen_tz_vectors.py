#!/usr/bin/env python3
"""Generate expected IANA transition vectors from Python's zoneinfo.

Output (TSV, no header): zone_name, transition_epoch_seconds,
offset_before_seconds, offset_after_seconds

One row per UTC-offset change between 1970-01-01 and 2100-01-01.
Offsets derive from zoneinfo independently of the Rust chrono-tz
implementation under test. The Rust test in src/sql/tz.rs asserts
these rows and derives PostgreSQL fold=0 wall->UTC expectations
from them alone.

The database version matters: historical/future rules are revised
between IANA releases, so the vectors are generated against pip
`tzdata==2025.2` (IANA 2025b) - the release bundled by chrono-tz
0.10.4, the Rust crate under test:

    pip install --target /tmp/tz2025 tzdata==2025.2
    GEN_TZPATH=/tmp/tz2025/tzdata/zoneinfo \\
        python3 scripts/gen_tz_vectors.py > tests/tz_transitions.txt

Usage: python3 scripts/gen_tz_vectors.py > tests/tz_transitions.txt
"""

import os
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, available_timezones

if os.environ.get("GEN_TZPATH"):
    import zoneinfo

    zoneinfo.reset_tzpath([os.environ["GEN_TZPATH"]])

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
END = datetime(2100, 1, 1, tzinfo=timezone.utc)
STEP_S = 7 * 24 * 3600


def offset_at(zone: ZoneInfo, epoch_seconds: int) -> int:
    dt = EPOCH + timedelta(seconds=epoch_seconds)
    off = dt.astimezone(zone).utcoffset()
    assert off is not None
    return int(off.total_seconds())


def transitions(name: str):
    zone = ZoneInfo(name)
    end = int((END - EPOCH).total_seconds())
    rows = []
    t = 0
    prev_off = offset_at(zone, t)
    while t < end:
        nxt = min(t + STEP_S, end)
        nxt_off = offset_at(zone, nxt)
        if nxt_off == prev_off:
            t = nxt
            continue
        # One or (rarely) two transitions inside (t, nxt]: walk them.
        cur_t, cur_off = t, prev_off
        while nxt_off != cur_off:
            lo, hi = cur_t, nxt
            while hi - lo > 1:
                mid = (lo + hi) // 2
                if offset_at(zone, mid) == cur_off:
                    lo = mid
                else:
                    hi = mid
            new_off = offset_at(zone, hi)
            rows.append((name, hi, cur_off, new_off))
            cur_t, cur_off = hi, new_off
        prev_off = nxt_off
        t = nxt
    return rows


def main():
    out = []
    for name in sorted(available_timezones()):
        out.extend(transitions(name))
    out.sort(key=lambda r: (r[0], r[1]))
    for name, epoch, before, after in out:
        print(f"{name}\t{epoch}\t{before}\t{after}")


if __name__ == "__main__":
    main()

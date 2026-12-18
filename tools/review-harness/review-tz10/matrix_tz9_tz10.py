#!/usr/bin/env python3
"""Arm-for-arm equivalence of convert_temporal_ns: tz9 (commit e3a2b49,
reconstructed verbatim below from `git show e3a2b49:src/sql/exec.rs`) vs tz10
(final tree, src/sql/exec.rs:11095).  Both implementations call the SAME
deterministic zone/date primitives, so any difference is a control-flow
difference in the conversion decision itself.

Builds the 7 (source kind) x 5 (target class) matrix, including DST-edge-like
wall times (offset flips by day), negative epochs, the TIMESTAMP_NULL sentinel,
infinity-like i64 extremes and extreme years, over 6 session zones.
Prints N per cell and the full matrix; ZERO differences are expected.

Negative control: --break injects a fault into the tz10 port (TimestampTz into
a timestamptz column returns wall_to_utc instead of identity) and the harness
must report mismatches, proving the comparison can fail.
"""
import random, sys

DAY = 86_400_000_000_000
NULL = -(2 ** 63)
MAX = 2 ** 63 - 1

SRCS = ["timestamp", "timestamptz", "date", "time", "timetz", "interval", "text_unknown"]
TGTS = ["timestamptz", "plain_timestamp", "date", "time", "other_column"]
ZONES = ["UTC", "+05:30", "-03", "Asia/Kathmandu", "America/New_York", "Pacific/Apia"]
ZONE_OFF = {"UTC": 0, "+05:30": 19800, "-03": -10800, "Asia/Kathmandu": 20700,
            "America/New_York": -14400, "Pacific/Apia": 39600}


class Zone:
    """Deterministic zone: offset flips by UTC day (DST-edge-like). Both ports
    call these same functions, so equivalence checks control flow only."""
    def __init__(self, name):
        self.name = name

    def _off(self, ns):
        return ZONE_OFF[self.name] + (3600 if (ns // DAY) % 2 else 0)

    def wall_to_utc(self, ns):
        return ns - self._off(ns) * 1_000_000_000

    def utc_to_wall(self, ns):
        return ns + self._off(ns) * 1_000_000_000


def sod(ns):
    return (ns // DAY) * DAY


class Def:
    def __init__(self, tgt):
        self.tgt = tgt

    @property
    def is_timestamp_ty(self):
        return self.tgt != "other_column"

    def is_timestamptz(self):
        return self.tgt == "timestamptz"

    def is_date(self):
        return self.tgt == "date"

    def is_time(self):
        return self.tgt == "time"


# --- tz9: verbatim control flow from git show e3a2b49:src/sql/exec.rs:11034 ---
def convert_tz9(src, ns, defn, zone):
    if ns == NULL or not defn.is_timestamp_ty:
        return ns
    # let zone = current_zone();  (unconditional in tz9)
    if src == "timestamp" or src == "date":
        if defn.is_timestamptz():
            return zone.wall_to_utc(ns)
        elif defn.is_date():
            return sod(ns)
        elif defn.is_time():
            return ns % DAY
        else:
            return ns
    elif src == "timestamptz":
        if defn.is_timestamptz():
            return ns
        elif defn.is_date():
            return sod(zone.utc_to_wall(ns))
        elif defn.is_time():
            return zone.utc_to_wall(ns) % DAY
        else:
            return zone.utc_to_wall(ns)
    else:
        return ns


# --- tz10: final tree src/sql/exec.rs:11095 ---
def convert_tz10(src, ns, defn, zone, break_it=False):
    if ns == NULL or not defn.is_timestamp_ty:
        return ns
    if defn.is_timestamptz():
        if src == "timestamptz":
            # injected fault for negative control
            return zone.wall_to_utc(ns) if break_it else ns
        elif src == "timestamp" or src == "date":
            return zone.wall_to_utc(ns)
        else:
            return ns
    elif defn.is_date():
        if src == "timestamptz":
            return sod(zone.utc_to_wall(ns))
        elif src == "timestamp" or src == "date":
            return sod(ns)
        else:
            return ns
    elif defn.is_time():
        if src == "timestamptz":
            return zone.utc_to_wall(ns) % DAY
        elif src == "timestamp" or src == "date":
            return ns % DAY
        else:
            return ns
    else:
        if src == "timestamptz":
            return zone.utc_to_wall(ns)
        else:
            return ns


def corpus(seed=20261220, per_cell=2500):
    rng = random.Random(seed)
    vals = [NULL, NULL + 1, 0, -1, -DAY, DAY - 1, MAX, MAX - 1, -MAX,
            -2208988800 * 10**9, 253402300799 * 10**9]
    # DST gap/overlap-like walls: the day-flip boundary and neighbourhoods
    for d in (-1, 0, 1, 2):
        base = d * DAY
        for k in (-1800, -1, 0, 1, 1800, 3600, 7200):
            vals.append(base + k * 10**9)
    vals += [rng.randrange(-(2 ** 55), 2 ** 55) for _ in range(per_cell)]
    return vals


def main():
    break_it = "--break" in sys.argv
    rng = random.Random(20261220)
    vals = corpus()
    total = 0; diffs = 0
    print("SEED=20261220 N_VALUES_PER_CELL=%d ZONES=%d BREAK=%s" %
          (len(vals), len(ZONES), break_it), flush=True)
    print("src\\tgt | " + " | ".join("%-15s" % t for t in TGTS), flush=True)
    for src in SRCS:
        cells = []
        for tgt in TGTS:
            defn = Def(tgt)
            n = 0; bad = 0
            for zi, zname in enumerate(ZONES):
                zone = Zone(zname)
                for ns in vals:
                    # rotate the corpus per zone so each cell sees a different sample
                    v = vals[(ns + zi * 7919) % len(vals)] if isinstance(ns, int) else ns
                    a = convert_tz9(src, v, defn, zone)
                    b = convert_tz10(src, v, defn, zone, break_it)
                    n += 1
                    if a != b:
                        bad += 1
                        if bad <= 2:
                            print("  DIFF %s->%s zone=%s ns=%d tz9=%d tz10=%d" %
                                  (src, tgt, zname, v, a, b), flush=True)
            total += n; diffs += bad
            cells.append("%5d/%d" % (n, bad))
        print("%-11s| " % src + " | ".join("%-15s" % c for c in cells), flush=True)
    print("N=%d DIFFERENCES=%d VERDICT=%s" %
          (total, diffs, "ARM_EQUIVALENT" if diffs == 0 else "DIFFERENT"), flush=True)
    return 1 if (diffs == 0) == break_it else 0


if __name__ == "__main__":
    sys.exit(main())

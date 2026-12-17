#!/usr/bin/env python3
"""Generate TSV inputs for bench7.py (same row generators as bench4.py)."""
import datetime, os

BASE = datetime.datetime(2026, 1, 1)


def ts(i, mult=1_000_000):
    return (BASE + datetime.timedelta(microseconds=i * mult)).strftime("%Y-%m-%d %H:%M:%S.%f")


def write(name, rows):
    path = f"/dev/shm/{name}.tsv"
    if os.path.exists(path):
        print("skip", path)
        return
    t0 = datetime.datetime.now()
    with open(path, "w") as f:
        buf = []
        for r in rows:
            buf.append("\t".join(map(str, r)) + "\n")
            if len(buf) >= 200000:
                f.write("".join(buf)); buf = []
        if buf:
            f.write("".join(buf))
    print("wrote", path, (datetime.datetime.now() - t0).total_seconds())


write("b1", ((i, ("abc%06d" % i) if i % 100 == 0 else ("row%06d" % i), repr(i * 1.5)) for i in range(1, 1000001)))
write("b5", ((i, repr(i * 1.5)) for i in range(1, 5000001)))
write("sb", ((ts(i), i % 1000) for i in range(1, 1000001)))
write("tr", (("S%03d" % (i % 50), ts(i), repr((i % 10000) / 100.0), i % 1000) for i in range(1, 1000001)))
write("q", (("S%03d" % (i % 50), ts(i * 10), repr((i % 10000) / 100.0)) for i in range(1, 100001)))

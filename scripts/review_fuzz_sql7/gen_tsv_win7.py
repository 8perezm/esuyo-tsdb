#!/usr/bin/env python3
"""Small TSV set for the window / GROUP BY float timing investigation."""
import os


def write(name, rows):
    path = f"/dev/shm/t6-{name}.tsv"
    if os.path.exists(path):
        print("skip", path, flush=True)
        return
    with open(path, "w") as f:
        buf = []
        for r in rows:
            buf.append("\t".join(map(str, r)) + "\n")
            if len(buf) >= 200000:
                f.write("".join(buf)); buf = []
        if buf:
            f.write("".join(buf))
    print("wrote", path, flush=True)


write("b1", ((i, ("abc%06d" % i) if i % 100 == 0 else ("row%06d" % i), repr(i * 1.5)) for i in range(1, 1000001)))
write("b5", ((i, repr(i * 1.5)) for i in range(1, 5000001)))
write("gf", ((i, i % 1000) for i in range(1, 1000001)))

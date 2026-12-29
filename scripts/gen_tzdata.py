#!/usr/bin/env python3
"""Generate src/sql/tzdata.bin: IANA transition tables for the engine.

Reads the system zoneinfo database (TZif files under --zoneinfo-dir,
default /usr/share/zoneinfo) and emits a compact binary blob consumed
by src/sql/tz.rs (include_bytes!). This pins the engine's tzdata to
the exact version the tables were generated from -- see the blob
header version (tzdata 2026f when generated on Ubuntu's tzdata
2026f-0ubuntu0.24.04.1). To update: install the new tzdata, re-run
this script, commit the regenerated blob, and update the version
note in <https://tsdb.esuyo.com/docs/query/time-filters/>.

Per zone the blob stores: the TZif types (utc offset, dst flag,
abbreviation), the explicit transitions, the pre-first-transition
type (probed from zoneinfo so it matches CPython/glibc semantics),
and the POSIX TZ footer string (evaluated by the engine for
instants after the last explicit transition).
"""

import argparse
import os
import struct
import sys
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

MAGIC = 0x545A4442  # 'TZDB' little-endian


def parse_tzif(data: bytes):
    """Return (types, transitions, footer) for a TZif v2/v3 file.

    types: list of (offset_sec, is_dst, abbrev)
    transitions: list of (epoch_sec, type_index)
    """
    if data[:4] != b"TZif":
        raise ValueError("not a TZif file")
    version = data[4:5]

    def header(off):
        vals = struct.unpack_from(">6I", data, off + 20)
        # isutcnt, isstdcnt, leapcnt, timecnt, typecnt, charcnt
        return vals

    def block_size(h, tsize):
        isutcnt, isstdcnt, leapcnt, timecnt, typecnt, charcnt = h
        return timecnt * (tsize + 1) + typecnt * 6 + charcnt + leapcnt * (tsize + 4) + isstdcnt + isutcnt

    isutcnt, isstdcnt, leapcnt, timecnt, typecnt, charcnt = header(0)
    if version in (b"2", b"3", b"4"):
        off = 44 + block_size(header(0), 4)
        h2 = header(off)
        isutcnt, isstdcnt, leapcnt, timecnt, typecnt, charcnt = h2
        p = off + 44
        tsize = 8
    else:
        p = 44
        tsize = 4
    fmt = ">q" if tsize == 8 else ">i"
    times = []
    for _ in range(timecnt):
        (t,) = struct.unpack_from(fmt, data, p)
        p += tsize
        times.append(t)
    idxs = list(data[p:p + timecnt])
    p += timecnt
    types_raw = []
    for _ in range(typecnt):
        off_sec, isdst = struct.unpack_from(">iB", data, p)
        ab_idx = data[p + 5]
        p += 6
        types_raw.append((off_sec, isdst, ab_idx))
    chars = data[p:p + charcnt]
    p += charcnt

    def abbrev(i):
        end = chars.index(b"\0", i)
        return chars[i:end].decode("ascii", "replace")

    types = [(o, d, abbrev(a)) for (o, d, a) in types_raw]
    transitions = list(zip(times, idxs))
    footer = ""
    if version in (b"2", b"3", b"4"):
        rest = data[p + leapcnt * (tsize + 4) + isstdcnt + isutcnt:]
        if rest.startswith(b"\n"):
            end = rest.find(b"\n", 1)
            if end > 0:
                footer = rest[1:end].decode("ascii", "replace")
    return types, transitions, footer


def initial_type_index(name, types, transitions):
    """Type in effect before the first transition, probed from zoneinfo."""
    if not transitions:
        return 0
    zi = ZoneInfo(name)
    first_epoch = transitions[0][0]
    dt = datetime.fromtimestamp(first_epoch - 1, tz=timezone.utc).astimezone(zi)
    off = int(dt.utcoffset().total_seconds())
    dst = 1 if dt.dst() and dt.dst().total_seconds() != 0 else 0
    ab = dt.tzname() or ""
    for i, (o, d, a) in enumerate(types):
        if o == off and (d != 0) == (dst != 0) and a == ab:
            return i
    # fall back: first non-DST type, else type 0 (tzcode rule)
    for i, (_, d, _) in enumerate(types):
        if d == 0:
            return i
    return 0


def collect_names(zoneinfo_dir):
    import zoneinfo as zim

    names = set(zim.available_timezones())
    # include Etc/* and friends even if the host's available_timezones
    # disagrees; every regular file with a slash or a known top-level
    # zone name that parses as TZif.
    skip_dirs = {"posix", "right"}
    for root, dirs, files in os.walk(zoneinfo_dir):
        dirs[:] = [d for d in dirs if d not in skip_dirs]
        for f in files:
            path = os.path.join(root, f)
            rel = os.path.relpath(path, zoneinfo_dir)
            if rel in ("tzdata.zi", "zone.tab", "zone1979.tab", "zonenow.tab",
                       "posixrules", "localtime", "leapseconds", "leap-seconds.list",
                       "+VERSION", "README"):
                continue
            names.add(rel)
    return sorted(names)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--zoneinfo-dir", default="/usr/share/zoneinfo")
    ap.add_argument("--out", default="src/sql/tzdata.bin")
    args = ap.parse_args()

    names = collect_names(args.zoneinfo_dir)
    zones = []
    for name in names:
        path = os.path.join(args.zoneinfo_dir, name)
        try:
            with open(path, "rb") as fh:
                data = fh.read()
            types, transitions, footer = parse_tzif(data)
        except Exception as exc:  # noqa: BLE001 - report and skip
            print(f"skip {name}: {exc}", file=sys.stderr)
            continue
        init_idx = initial_type_index(name, types, transitions)
        zones.append((name, types, transitions, init_idx, footer))

    out = bytearray()
    out += struct.pack("<II", MAGIC, len(zones))
    index_at = len(out)
    out += b"\0" * (len(zones) * (2 + 4 + 4))  # placeholder, name lens vary
    # Build index entries with real offsets after data is placed.
    entries = []
    for name, types, transitions, init_idx, footer in zones:
        data_at = len(out)
        blob = bytearray()
        fb = footer.encode("ascii", "replace")
        blob += struct.pack("<B", len(fb)) + fb
        blob += struct.pack("<B", len(types))
        for off_sec, isdst, ab in types:
            abb = ab.encode("ascii", "replace")
            blob += struct.pack("<iB", off_sec, isdst) + struct.pack("<H", len(abb)) + abb
        blob += struct.pack("<B", init_idx)
        blob += struct.pack("<I", len(transitions))
        for epoch, tidx in transitions:
            blob += struct.pack("<qB", epoch, tidx)
        out += blob
        entries.append((name, data_at, len(blob)))
    # index: u16 name_len, name, u32 offset, u32 len -- but index sits
    # before data; rewrite: header is magic+count, then index, then
    # data. We placed data right after a fixed-size placeholder, so
    # instead rebuild cleanly:
    final = bytearray()
    final += struct.pack("<II", MAGIC, len(zones))
    idx = bytearray()
    body = bytearray()
    for name, types, transitions, init_idx, footer in zones:
        nb = name.encode("ascii")
        fb = footer.encode("ascii", "replace")
        blob = bytearray()
        blob += struct.pack("<B", len(fb)) + fb
        blob += struct.pack("<B", len(types))
        for off_sec, isdst, ab in types:
            abb = ab.encode("ascii", "replace")
            blob += struct.pack("<iB", off_sec, isdst) + struct.pack("<H", len(abb)) + abb
        blob += struct.pack("<B", init_idx)
        blob += struct.pack("<I", len(transitions))
        for epoch, tidx in transitions:
            blob += struct.pack("<qB", epoch, tidx)
        # offset patched below once index size is known
        idx += struct.pack("<H", len(nb)) + nb + struct.pack("<II", 0, len(blob))
        body += blob
    # patch offsets
    pos = 8
    patched = bytearray()
    base = 8 + len(idx)
    running = base
    for name, types, transitions, init_idx, footer in zones:
        nb = name.encode("ascii")
        # find this entry's offset field: entries are sequential
        patched += struct.pack("<H", len(nb)) + nb
        patched += struct.pack("<II", running, 0)
        # data len filled below by walking body sizes
        running += 0  # recomputed in second pass
        pos += 2 + len(nb) + 8
    # second pass with real lengths
    body_sizes = []
    for name, types, transitions, init_idx, footer in zones:
        fb = footer.encode("ascii", "replace")
        size = 1 + len(fb) + 1
        for _, _, ab in types:
            size += 4 + 1 + 2 + len(ab.encode("ascii", "replace"))
        size += 1 + 4 + len(transitions) * 9
        body_sizes.append(size)
    patched = bytearray()
    running = base
    for (name, _, _, _, _), size in zip(zones, body_sizes):
        nb = name.encode("ascii")
        patched += struct.pack("<H", len(nb)) + nb + struct.pack("<II", running, size)
        running += size
    final += patched + body
    assert len(final) == base + len(body), (len(final), base + len(body))

    with open(args.out, "wb") as fh:
        fh.write(final)
    print(f"wrote {args.out}: {len(zones)} zones, {len(final)} bytes")


if __name__ == "__main__":
    main()

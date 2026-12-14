#!/usr/bin/env python3
"""Real-client check of COPY TO STDOUT framing bytes and command tags.

Uses psycopg 3 over a real PostgreSQL-protocol connection. For text,
CSV HEADER and binary formats, over both zero- and non-zero-row tables,
it reads every raw CopyData payload with ``Copy.read()`` and checks the
command tag's row count via ``cursor.rowcount`` (libpq derives it from
the ``CommandComplete`` tag's ``COPY n`` count).

A zero-row COPY must still send the CSV HEADER line and, for binary, the
19-byte ``PGCOPY`` signature header plus the 2-byte ``0xFFFF`` trailer,
exactly as PostgreSQL does -- while reporting ``COPY 0`` (pgwire's
CopyData row counter is bypassed for that case on the server side).

Usage:
    python scripts/check_copy_out_bytes.py [dsn]

Default DSN targets 127.0.0.1:<port> user esuyo dbname esuyo with trust
auth; set COPY_BYTES_PORT or pass a DSN as the first argument.
"""

import os
import sys

import psycopg

BIN_HEADER = b"PGCOPY\n\xff\r\n\x00" + (0).to_bytes(4, "big") + (0).to_bytes(4, "big")
BIN_TRAILER = b"\xff\xff"


def check(name, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    print(f"[{status}] {name} {detail}")
    if not cond:
        raise SystemExit(f"FAILED: {name} {detail}")


def read_copy(cur, sql):
    """Return (raw CopyData payloads, command tag row count) for a COPY TO."""
    with cur.copy(sql) as copy:
        chunks = []
        while True:
            data = copy.read()
            if not data:
                break
            chunks.append(bytes(data))
    # psycopg's Copy sets cursor.rowcount from the final CommandComplete
    # tag (COPY n), which is exactly the count under test.
    return chunks, cur.rowcount


def main():
    port = os.environ.get("COPY_BYTES_PORT", "15433")
    default_dsn = (
        f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo"
    )
    dsn = sys.argv[1] if len(sys.argv) > 1 else default_dsn
    conn = psycopg.connect(dsn, autocommit=True)
    cur = conn.cursor()

    for table in ("copybytes_empty", "copybytes_full"):
        cur.execute(f"DROP TABLE IF EXISTS {table}")
    cur.execute(
        "CREATE TABLE copybytes_empty (ts TIMESTAMP, sym SYMBOL, px DOUBLE)"
    )
    cur.execute(
        "CREATE TABLE copybytes_full (ts TIMESTAMP, sym SYMBOL, px DOUBLE)"
    )
    cur.execute(
        "INSERT INTO copybytes_full VALUES "
        "('2026-12-11 10:00:00', 'A', 1.5), "
        "('2026-12-11 10:00:01', 'B', 2.5), "
        "('2026-12-11 10:00:02', 'C', 3.5)"
    )

    for table, nrows in (("copybytes_empty", 0), ("copybytes_full", 3)):
        # --- text ----------------------------------------------------
        chunks, rowcount = read_copy(cur, f"COPY {table} TO STDOUT")
        check(f"{table} text tag count", rowcount == nrows, f"rowcount={rowcount}")
        check(f"{table} text chunk count", len(chunks) == nrows, f"chunks={chunks}")

        # --- CSV with HEADER ------------------------------------------
        chunks, rowcount = read_copy(
            cur, f"COPY {table} TO STDOUT WITH (FORMAT csv, HEADER true)"
        )
        check(f"{table} csv tag count", rowcount == nrows, f"rowcount={rowcount}")
        if nrows == 0:
            check(
                f"{table} csv header bytes",
                chunks == [b"ts,sym,px\n"],
                f"chunks={chunks}",
            )
        else:
            check(
                f"{table} csv header + rows",
                len(chunks) == nrows and chunks[0].startswith(b"ts,sym,px\n"),
                f"chunks={chunks}",
            )

        # --- binary ---------------------------------------------------
        chunks, rowcount = read_copy(
            cur, f"COPY {table} TO STDOUT WITH (FORMAT binary)"
        )
        check(f"{table} binary tag count", rowcount == nrows, f"rowcount={rowcount}")
        if nrows == 0:
            check(
                f"{table} binary header/trailer bytes",
                chunks == [BIN_HEADER, BIN_TRAILER],
                f"chunks={[c.hex() for c in chunks]}",
            )
        else:
            check(
                f"{table} binary header + rows + trailer",
                len(chunks) == nrows + 1
                and chunks[0].startswith(BIN_HEADER)
                and chunks[-1] == BIN_TRAILER,
                f"chunks={[c.hex() for c in chunks]}",
            )

    conn.close()
    print("ALL COPY OUT BYTE CHECKS PASSED")


if __name__ == "__main__":
    main()

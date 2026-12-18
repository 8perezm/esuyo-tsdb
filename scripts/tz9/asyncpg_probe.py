#!/usr/bin/env python3
"""tz9 F4 probe: asyncpg typed (binary) temporal parameter binding against esuyo.
Usage: python3 asyncpg_probe.py <port> [user] [password]"""
import asyncio
import sys
from datetime import date, datetime, time, timedelta, timezone

sys.path.insert(0, "/home/miguel/bench/tools/pylib")
import asyncpg  # noqa: E402


async def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 23462
    user = sys.argv[2] if len(sys.argv) > 2 else "esuyo"
    password = sys.argv[3] if len(sys.argv) > 3 else "change-me"
    conn = await asyncpg.connect(host="127.0.0.1", port=port, user=user,
                                 password=password, database="esuyo")
    passed = failed = 0

    async def case(name, coro):
        nonlocal passed, failed
        try:
            await coro
            print(f"CASE {name} OK")
            passed += 1
        except Exception as e:  # noqa: BLE001
            print(f"CASE {name} FAIL {type(e).__name__}: {e}")
            failed += 1

    await conn.execute("DROP TABLE IF EXISTS t4")
    # NB: no interval column type (ES pre-existing limit) and ts (the
    # designated column) is always supplied.
    dummy = "TIMESTAMP '2024-06-15 12:00:00'"
    await conn.execute(
        "CREATE TABLE t4(id int primary key, ts timestamp, tz timestamptz, "
        "d date, tm time)"
    )
    _ = dummy
    naive = datetime(2024, 6, 15, 12, 0, 0)
    aware = naive.replace(tzinfo=timezone.utc)
    ts = "TIMESTAMP '2024-06-15 12:00:00'"
    await case("datetime-naive", conn.execute(
        f"INSERT INTO t4 VALUES (1, $1, NULL, NULL, NULL)", naive))
    await case("datetime-aware", conn.execute(
        f"INSERT INTO t4 VALUES (2, {ts}, $1, NULL, NULL)", aware))
    await case("date", conn.execute(
        f"INSERT INTO t4 VALUES (3, {ts}, NULL, $1, NULL)", date(2024, 6, 15)))
    await case("time", conn.execute(
        f"INSERT INTO t4 VALUES (4, {ts}, NULL, NULL, $1)", time(12, 30, 0)))
    await case("timedelta-select", conn.fetchval(
        "SELECT $1::text", timedelta(hours=2)))
    await case("str-control", conn.execute(
        "INSERT INTO t4 VALUES (6, $1::timestamp, NULL, NULL, NULL)",
        "2024-06-15 12:00:00"))
    rows = await conn.fetch("SELECT id, ts::text, tz::text, d::text FROM t4 ORDER BY id")
    for r in rows:
        print("ROW", tuple(r))
    print(f"SUMMARY pass={passed} fail={failed}")
    await conn.close()


if __name__ == "__main__":
    asyncio.run(main())

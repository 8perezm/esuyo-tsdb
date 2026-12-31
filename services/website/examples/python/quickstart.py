import os
from datetime import datetime

import psycopg

conn = psycopg.connect(
    host=os.environ.get("ESUYO_HOST", "127.0.0.1"),
    port=int(os.environ.get("ESUYO_PORT", "5432")),
    dbname="esuyo",
    user="esuyo",
    password=os.environ["ESUYO_PASSWORD"],
    autocommit=True,
)

with conn, conn.cursor() as cur:
    # Start from an empty table so that you can run the program again.
    cur.execute("DROP TABLE IF EXISTS readings")
    cur.execute("CREATE TABLE readings (ts TIMESTAMP, sensor SYMBOL, temperature DOUBLE)")

    cur.executemany(
        "INSERT INTO readings VALUES (%s, %s, %s)",
        [
            (datetime(2026, 12, 11, 10, 0), "boiler", 71.5),
            (datetime(2026, 12, 11, 10, 20), "boiler", 73.5),
            (datetime(2026, 12, 11, 10, 40), "freezer", -18.0),
            (datetime(2026, 12, 11, 11, 10), "boiler", 74.0),
            (datetime(2026, 12, 11, 11, 30), "freezer", -19.0),
        ],
    )
    print("inserted", cur.rowcount, "rows")

    print("hourly average:")
    cur.execute(
        "SELECT ts, sensor, avg(temperature) FROM readings SAMPLE BY 1h ORDER BY ts, sensor"
    )
    for ts, sensor, average in cur:
        print(" ", ts, sensor, average)

    print("boiler since 10:15:")
    cur.execute(
        "SELECT ts, temperature FROM readings WHERE sensor = %s AND ts >= %s ORDER BY ts",
        ("boiler", datetime(2026, 12, 11, 10, 15)),
    )
    for ts, temperature in cur:
        print(" ", ts, temperature)

    try:
        cur.execute("SELECT * FROM missing_table")
    except psycopg.Error as error:
        if error.sqlstate != "42P01":  # undefined table
            raise
        print("expected error", error.sqlstate, error.diag.message_primary)

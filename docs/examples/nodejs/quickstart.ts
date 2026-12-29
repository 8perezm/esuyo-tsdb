import pg from "pg";

// TIMESTAMP values are UTC. These two settings make `pg` read and send them
// as UTC instead of the local time of your machine.
pg.types.setTypeParser(pg.types.builtins.TIMESTAMP, (text) => new Date(text.replace(" ", "T") + "Z"));
pg.defaults.parseInputDatesAsUTC = true;

interface Reading {
  ts: Date;
  temperature: number;
}

interface HourlyAverage {
  ts: Date;
  sensor: string;
  avg: number;
}

const client = new pg.Client({
  host: process.env.ESUYO_HOST ?? "127.0.0.1",
  port: Number(process.env.ESUYO_PORT ?? 5432),
  database: "esuyo",
  user: "esuyo",
  password: process.env.ESUYO_PASSWORD,
});
await client.connect();

try {
  // Start from an empty table so that you can run the program again.
  await client.query("DROP TABLE IF EXISTS readings");
  await client.query("CREATE TABLE readings (ts TIMESTAMP, sensor SYMBOL, temperature DOUBLE)");

  const rows: [Date, string, number][] = [
    [new Date("2026-12-11T10:00:00Z"), "boiler", 71.5],
    [new Date("2026-12-11T10:20:00Z"), "boiler", 73.5],
    [new Date("2026-12-11T10:40:00Z"), "freezer", -18.0],
    [new Date("2026-12-11T11:10:00Z"), "boiler", 74.0],
    [new Date("2026-12-11T11:30:00Z"), "freezer", -19.0],
  ];
  let inserted = 0;
  for (const row of rows) {
    const result = await client.query("INSERT INTO readings VALUES ($1, $2, $3)", row);
    inserted += result.rowCount ?? 0;
  }
  console.log("inserted", inserted, "rows");

  console.log("hourly average:");
  const hourly = await client.query<HourlyAverage>(
    "SELECT ts, sensor, avg(temperature) FROM readings SAMPLE BY 1h ORDER BY ts, sensor",
  );
  for (const row of hourly.rows) {
    console.log(" ", row.ts.toISOString(), row.sensor, row.avg);
  }

  console.log("boiler since 10:15:");
  const recent = await client.query<Reading>(
    "SELECT ts, temperature FROM readings WHERE sensor = $1 AND ts >= $2 ORDER BY ts",
    ["boiler", new Date("2026-12-11T10:15:00Z")],
  );
  for (const row of recent.rows) {
    console.log(" ", row.ts.toISOString(), row.temperature);
  }

  try {
    await client.query("SELECT * FROM missing_table");
  } catch (error) {
    if (!(error instanceof pg.DatabaseError) || error.code !== "42P01") throw error; // undefined table
    console.log("expected error", error.code, error.message);
  }
} finally {
  await client.end();
}

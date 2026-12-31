using System.Globalization;
using Npgsql;

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;

var login = new NpgsqlConnectionStringBuilder
{
    Host = Environment.GetEnvironmentVariable("ESUYO_HOST") ?? "127.0.0.1",
    Port = int.Parse(Environment.GetEnvironmentVariable("ESUYO_PORT") ?? "5432"),
    Database = "esuyo",
    Username = "esuyo",
    Password = Environment.GetEnvironmentVariable("ESUYO_PASSWORD"),
};

await using var dataSource = NpgsqlDataSource.Create(login.ConnectionString);
await using var db = await dataSource.OpenConnectionAsync();

async Task Run(string sql)
{
    await using var command = new NpgsqlCommand(sql, db);
    await command.ExecuteNonQueryAsync();
}

// Start from an empty table so that you can run the program again.
await Run("DROP TABLE IF EXISTS readings");
await Run("CREATE TABLE readings (ts TIMESTAMP, sensor SYMBOL, temperature DOUBLE)");

// TIMESTAMP values are UTC. Npgsql takes a DateTime of unspecified kind for them.
static DateTime At(int hour, int minute) => new(2026, 12, 11, hour, minute, 0);

var inserted = 0;
foreach (var (ts, sensor, temperature) in new[]
{
    (At(10, 0), "boiler", 71.5),
    (At(10, 20), "boiler", 73.5),
    (At(10, 40), "freezer", -18.0),
    (At(11, 10), "boiler", 74.0),
    (At(11, 30), "freezer", -19.0),
})
{
    await using var insert = new NpgsqlCommand("INSERT INTO readings VALUES ($1, $2, $3)", db)
    {
        Parameters = { new() { Value = ts }, new() { Value = sensor }, new() { Value = temperature } },
    };
    inserted += await insert.ExecuteNonQueryAsync();
}
Console.WriteLine($"inserted {inserted} rows");

Console.WriteLine("hourly average:");
await using (var query = new NpgsqlCommand(
    "SELECT ts, sensor, avg(temperature) FROM readings SAMPLE BY 1h ORDER BY ts, sensor", db))
await using (var rows = await query.ExecuteReaderAsync())
{
    while (await rows.ReadAsync())
    {
        Console.WriteLine($"  {rows.GetDateTime(0):s} {rows.GetString(1)} {rows.GetDouble(2)}");
    }
}

Console.WriteLine("boiler since 10:15:");
await using (var query = new NpgsqlCommand(
    "SELECT ts, temperature FROM readings WHERE sensor = $1 AND ts >= $2 ORDER BY ts", db)
{
    Parameters = { new() { Value = "boiler" }, new() { Value = At(10, 15) } },
})
await using (var rows = await query.ExecuteReaderAsync())
{
    while (await rows.ReadAsync())
    {
        Console.WriteLine($"  {rows.GetDateTime(0):s} {rows.GetDouble(1)}");
    }
}

try
{
    await Run("SELECT * FROM missing_table");
}
catch (PostgresException error) when (error.SqlState == PostgresErrorCodes.UndefinedTable)
{
    Console.WriteLine($"expected error {error.SqlState} {error.MessageText}");
}

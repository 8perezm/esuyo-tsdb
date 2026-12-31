package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func main() {
	ctx := context.Background()
	address := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword("esuyo", os.Getenv("ESUYO_PASSWORD")),
		Host:   net.JoinHostPort(env("ESUYO_HOST", "127.0.0.1"), env("ESUYO_PORT", "5432")),
		Path:   "esuyo",
	}
	conn, err := pgx.Connect(ctx, address.String())
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close(ctx)

	// Start from an empty table so that you can run the program again.
	for _, sql := range []string{
		"DROP TABLE IF EXISTS readings",
		"CREATE TABLE readings (ts TIMESTAMP, sensor SYMBOL, temperature DOUBLE)",
	} {
		if _, err := conn.Exec(ctx, sql); err != nil {
			log.Fatal(err)
		}
	}

	at := func(hour, minute int) time.Time {
		return time.Date(2026, 12, 11, hour, minute, 0, 0, time.UTC)
	}
	inserted := int64(0)
	for _, r := range []struct {
		ts          time.Time
		sensor      string
		temperature float64
	}{
		{at(10, 0), "boiler", 71.5},
		{at(10, 20), "boiler", 73.5},
		{at(10, 40), "freezer", -18.0},
		{at(11, 10), "boiler", 74.0},
		{at(11, 30), "freezer", -19.0},
	} {
		tag, err := conn.Exec(ctx, "INSERT INTO readings VALUES ($1, $2, $3)", r.ts, r.sensor, r.temperature)
		if err != nil {
			log.Fatal(err)
		}
		inserted += tag.RowsAffected()
	}
	fmt.Println("inserted", inserted, "rows")

	fmt.Println("hourly average:")
	rows, err := conn.Query(ctx,
		"SELECT ts, sensor, avg(temperature) FROM readings SAMPLE BY 1h ORDER BY ts, sensor")
	if err != nil {
		log.Fatal(err)
	}
	var ts time.Time
	var sensor string
	var value float64
	_, err = pgx.ForEachRow(rows, []any{&ts, &sensor, &value}, func() error {
		fmt.Println(" ", ts.Format(time.RFC3339), sensor, value)
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("boiler since 10:15:")
	rows, err = conn.Query(ctx,
		"SELECT ts, temperature FROM readings WHERE sensor = $1 AND ts >= $2 ORDER BY ts",
		"boiler", at(10, 15))
	if err != nil {
		log.Fatal(err)
	}
	_, err = pgx.ForEachRow(rows, []any{&ts, &value}, func() error {
		fmt.Println(" ", ts.Format(time.RFC3339), value)
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}

	_, err = conn.Exec(ctx, "SELECT * FROM missing_table")
	var serverError *pgconn.PgError
	if !errors.As(err, &serverError) || serverError.Code != "42P01" { // undefined table
		log.Fatal("unexpected: ", err)
	}
	fmt.Println("expected error", serverError.Code, serverError.Message)
}

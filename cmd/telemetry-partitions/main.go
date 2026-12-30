// Command telemetry-partitions prepares upcoming partitions in an initialized database.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"iot/internal/pgstore"
)

func main() {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		log.Fatal("POSTGRES_DSN is required")
	}
	store, err := pgstore.OpenPostgresStore(dsn, 0)
	if err != nil {
		log.Fatal("cannot connect to PostgreSQL for partition maintenance")
	}
	defer store.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if err := store.PrepareTelemetryPartitions(ctx); err != nil {
		log.Fatalf("partition maintenance failed: %v", err)
	}
	log.Print("Telemetry partition maintenance complete")
}

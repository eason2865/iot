package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"iot/internal/platform"
)

func main() {
	partitions := flag.Bool("partitions-only", false, "only prepare upcoming telemetry partitions in an initialized database")
	flag.Parse()
	if flag.NArg() != 0 {
		log.Fatal("unexpected migration argument")
	}
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		log.Fatal("POSTGRES_DSN is required")
	}
	store, err := platform.OpenPostgresStore(dsn, 0, false)
	if err != nil {
		log.Fatal("cannot connect to PostgreSQL for migration")
	}
	defer store.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if *partitions {
		if err := store.PrepareTelemetryPartitions(ctx); err != nil {
			log.Fatalf("partition maintenance failed: %v", err)
		}
		log.Print("Telemetry partition maintenance complete")
		return
	}
	if err := store.MigrateSchema(ctx); err != nil {
		log.Fatalf("PostgreSQL migration failed: %v", err)
	}
	log.Print("PostgreSQL migration complete")
}

package main

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"iot/internal/telemetry"
)

func main() {
	tenant := flag.String("tenant", "", "tenant ID")
	start := flag.String("from", "", "inclusive receipt time (RFC3339)")
	end := flag.String("to", "", "exclusive receipt time (RFC3339, max 31 days)")
	out := flag.String("out", "", "new .jsonl.gz file")
	flag.Parse()
	from, err := time.Parse(time.RFC3339, *start)
	to, endErr := time.Parse(time.RFC3339, *end)
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" || *tenant == "" || *out == "" || err != nil || endErr != nil || flag.NArg() != 0 {
		flag.Usage()
		log.Fatal("POSTGRES_DSN and all four flags are required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatal("cannot open PostgreSQL")
	}
	defer db.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var stats telemetry.ArchiveStats
	checksum, err := writeArchive(*out, func(w io.Writer) error {
		var exportErr error
		stats, exportErr = telemetry.ExportWindow(ctx, db, *tenant, from, to, w)
		return exportErr
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("exported=%d skipped=%d sha256=%s\n", stats.Exported, stats.Skipped, checksum)
}

// Publish only a closed, complete gzip stream. Link refuses to overwrite even
// if another export finished while we were reading the same window.
func writeArchive(dest string, export func(io.Writer) error) (string, error) {
	f, err := os.CreateTemp(filepath.Dir(dest), ".telemetry-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	digest := sha256.New()
	gz := gzip.NewWriter(io.MultiWriter(f, digest))
	if err := export(gz); err != nil {
		return "", err
	}
	if err := gz.Close(); err != nil {
		return "", err
	}
	if err := f.Sync(); err != nil {
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	if err := os.Link(f.Name(), dest); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", digest.Sum(nil)), nil
}

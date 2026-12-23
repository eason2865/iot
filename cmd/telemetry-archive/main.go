package main

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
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

	"iot/internal/objectstore"
	telemetrypg "iot/internal/telemetry/postgres"
)

func main() {
	tenant := flag.String("tenant", "", "tenant ID")
	start := flag.String("from", "", "inclusive receipt time (RFC3339)")
	end := flag.String("to", "", "exclusive receipt time (RFC3339, max 31 days)")
	out := flag.String("out", "", "new .jsonl.gz file")
	ship := flag.Bool("ship", false, "archive completed batches to S3 and evict verified raw payloads")
	rawDays := flag.Int("raw-days", 30, "online payload days, including rejected samples")
	receiptDays := flag.Int("receipt-days", 90, "deduplication days, longer than maximum replay window")
	batches := flag.Int("batches", 100, "maximum batches per run")
	restore := flag.String("restore", "", "download one catalogued object to -out and verify before publishing")
	flag.Parse()
	from, err := time.Parse(time.RFC3339, *start)
	to, endErr := time.Parse(time.RFC3339, *end)
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" || flag.NArg() != 0 || (*ship && (*tenant != "" || *out != "" || *restore != "" || *start != "" || *end != "" || *rawDays < 7 || *receiptDays <= *rawDays || *batches < 1)) || (!*ship && (*tenant == "" || *out == "" || (*restore == "" && (err != nil || endErr != nil)))) {
		flag.Usage()
		log.Fatal("invalid archive options or missing POSTGRES_DSN")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatal("cannot open PostgreSQL")
	}
	defer db.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *ship {
		err = shipBatches(ctx, db, *rawDays, *receiptDays, *batches)
		statusCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		statusErr := telemetrypg.RecordArchiveResult(statusCtx, db, err != nil)
		cancel()
		if err != nil || statusErr != nil {
			log.Fatal(errors.Join(err, statusErr))
		}
		return
	}
	if *restore != "" {
		store, err := objectstore.OpenArchive()
		if err != nil {
			log.Fatal(err)
		}
		if err = telemetrypg.RestoreArchive(ctx, db, store, *tenant, *restore, *out); err != nil {
			log.Fatal(err)
		}
		return
	}
	var stats telemetrypg.ArchiveStats
	checksum, err := writeArchive(*out, func(w io.Writer) error {
		var exportErr error
		stats, exportErr = telemetrypg.ExportWindow(ctx, db, *tenant, from, to, w)
		return exportErr
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("exported=%d skipped=%d sha256=%s\n", stats.Exported, stats.Skipped, checksum)
}

func shipBatches(ctx context.Context, db *sql.DB, rawDays, receiptDays, batches int) error {
	store, err := objectstore.OpenArchive()
	if err != nil {
		return err
	}
	if err = telemetrypg.ExpireHistory(ctx, db, rawDays, receiptDays, batches); err != nil {
		return err
	}
	for range batches {
		op, cancel := context.WithTimeout(ctx, 3*time.Minute)
		n, err := telemetrypg.ArchiveBatch(op, db, store, rawDays)
		cancel()
		if err != nil || n == 0 {
			return err
		}
		log.Printf("verified and archived %d samples", n)
	}
	return nil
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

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

	"iot/internal/contracts"
	"iot/internal/objectstore"
	"iot/internal/telemetry/application"
	"iot/internal/telemetry/archive"
	telemetrypg "iot/internal/telemetry/postgres"
)

type options struct {
	tenant, out, restore          string
	ship                          bool
	rawDays, receiptDays, batches int
	from, to                      time.Time
}

func parseOptions(args []string) (options, error) {
	var o options
	fs := flag.NewFlagSet("telemetry-archive", flag.ContinueOnError)
	fs.StringVar(&o.tenant, "tenant", "", "tenant ID")
	start := fs.String("from", "", "inclusive receipt time (RFC3339)")
	end := fs.String("to", "", "exclusive receipt time (RFC3339, max 31 days)")
	fs.StringVar(&o.out, "out", "", "new .jsonl.gz file")
	fs.BoolVar(&o.ship, "ship", false, "archive completed batches to S3 and evict verified raw payloads")
	fs.IntVar(&o.rawDays, "raw-days", 30, "online payload days, including rejected samples")
	fs.IntVar(&o.receiptDays, "receipt-days", 90, "deduplication days")
	fs.IntVar(&o.batches, "batches", 1200, "maximum batches per run")
	fs.StringVar(&o.restore, "restore", "", "download one catalogued object to -out and verify before publishing")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() != 0 {
		return o, errors.New("unexpected positional arguments")
	}
	supplied := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { supplied[f.Name] = true })
	switch {
	case o.ship:
		if supplied["tenant"] || supplied["out"] || supplied["restore"] || supplied["from"] || supplied["to"] {
			return o, errors.New("-ship cannot be combined with export or restore options")
		}
		if o.rawDays < 7 || o.receiptDays <= o.rawDays || o.batches < 1 {
			return o, errors.New("require receipt-days > raw-days >= 7 and positive batches")
		}
	case supplied["raw-days"] || supplied["receipt-days"] || supplied["batches"]:
		return o, errors.New("retention and batch options require -ship")
	case !contracts.IsValidTenantID(o.tenant) || o.out == "":
		return o, errors.New("valid -tenant and -out required")
	case supplied["restore"]:
		if o.restore == "" || supplied["from"] || supplied["to"] {
			return o, errors.New("-restore requires an object key and no time window")
		}
	default:
		var err error
		if o.from, err = time.Parse(time.RFC3339, *start); err != nil {
			return o, fmt.Errorf("-from: %w", err)
		}
		if o.to, err = time.Parse(time.RFC3339, *end); err != nil {
			return o, fmt.Errorf("-to: %w", err)
		}
		if err = telemetrypg.ValidateExportWindow(o.tenant, o.from, o.to); err != nil {
			return o, err
		}
	}
	return o, nil
}

func main() {
	o, err := parseOptions(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		log.Fatal(err)
	}
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		log.Fatal("missing POSTGRES_DSN")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatal("cannot open PostgreSQL")
	}
	defer db.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if o.ship {
		err = shipBatches(ctx, db, o.rawDays, o.receiptDays, o.batches)
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			log.Print("archive stopped before completion")
			return
		}
		statusCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		statusErr := telemetrypg.RecordArchiveResult(statusCtx, db, err != nil)
		cancel()
		if err != nil || statusErr != nil {
			log.Fatal(errors.Join(err, statusErr))
		}
		return
	}
	if o.restore != "" {
		store, err := objectstore.OpenArchive()
		if err != nil {
			log.Fatal(err)
		}
		if err = telemetrypg.RestoreArchive(ctx, db, store, o.tenant, o.restore, o.out); err != nil {
			log.Fatal(err)
		}
		return
	}
	var stats telemetrypg.ArchiveStats
	checksum, err := writeArchive(o.out, func(w io.Writer) error {
		var exportErr error
		stats, exportErr = telemetrypg.ExportWindow(ctx, db, o.tenant, o.from, o.to, w)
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
	err = application.Ship(ctx, batches, func(batchCtx context.Context) (int, error) {
		return telemetrypg.ArchiveBatch(batchCtx, db, store, rawDays)
	}, log.Printf)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// A system failure must not start further retention work. Ship returns
	// a single Deferred only when it completed its budget without a fatal error.
	if _, deferred := err.(*archive.Deferred); err != nil && !deferred {
		return err
	}
	// Preserve partial failure even if a later batch succeeded. Previously
	// deferred tenants also keep the job red on an otherwise empty run.
	return errors.Join(err,
		telemetrypg.PendingArchiveFailures(ctx, db),
		telemetrypg.RefreshArchiveFlow(ctx, db, rawDays),
		telemetrypg.ExpireHistory(ctx, db, rawDays, receiptDays, batches),
	)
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

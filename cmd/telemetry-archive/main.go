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
	"iot/internal/objectstore"
	"iot/internal/telemetry"
)

func main() {
	tenant := flag.String("tenant", "", "tenant ID")
	start := flag.String("from", "", "inclusive receipt time (RFC3339)")
	end := flag.String("to", "", "exclusive receipt time (RFC3339, max 31 days)")
	out := flag.String("out", "", "new .jsonl.gz file")
	ship := flag.Bool("ship", false, "archive completed batches to S3 and evict verified raw payloads")
	rawDays := flag.Int("raw-days", 30, "online payload days")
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
	if *ship || *restore != "" {
		store, err := objectstore.OpenArchive()
		if err != nil {
			log.Fatal(err)
		}
		if *restore != "" {
			if err = download(ctx, db, store, *tenant, *restore, *out); err != nil {
				log.Fatal(err)
			}
			return
		}
		if err = telemetry.Maintain(ctx, db, *receiptDays, *batches); err != nil {
			log.Fatal(err)
		}
		for i := 0; i < *batches; i++ {
			op, cancel := context.WithTimeout(ctx, 3*time.Minute)
			n, err := telemetry.ArchiveBatch(op, db, store, *rawDays)
			cancel()
			if err != nil {
				log.Fatal(err)
			}
			if n == 0 {
				break
			}
			log.Printf("verified and archived %d samples", n)
		}
		return
	}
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

func download(ctx context.Context, db *sql.DB, store *objectstore.Store, tenant, key, out string) error {
	var want string
	if err := db.QueryRowContext(ctx, "SELECT sha256 FROM telemetry_archives WHERE tenant_id=$1 AND object_key=$2", tenant, key).Scan(&want); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(out), ".restore-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	defer temp.Close()
	sum := sha256.New()
	if err = store.Restore(ctx, key, io.MultiWriter(temp, sum)); err != nil {
		return err
	}
	if fmt.Sprintf("%x", sum.Sum(nil)) != want {
		return fmt.Errorf("archive checksum mismatch")
	}
	if err = temp.Close(); err != nil {
		return err
	}
	return os.Link(temp.Name(), out)
}

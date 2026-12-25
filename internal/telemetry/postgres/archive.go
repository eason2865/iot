package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"iot/internal/contracts"
	"iot/internal/readmodel"
)

// Identical JSONL records for manual export and automatic eviction.
const archiveJSON = `json_build_object('tenantId',tenant_id,'deviceId',device_id,'msgId',msg_id,
 'ts',ts,'type',type,'version',version,'modelVersion',model_version,'measurements',measurements,
 'receivedAt',to_char(received_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
 'activationVersion',activation_version,'backfill',backfill,'payload',payload)::text`

type ArchiveStats struct {
	Exported, Skipped int64
}

func ValidateExportWindow(tenant string, from, to time.Time) error {
	if !contracts.IsValidTenantID(tenant) || !from.Before(to) || to.Sub(from) > 31*24*time.Hour || from.Nanosecond()%1000 != 0 || to.Nanosecond()%1000 != 0 {
		return errors.New("expected tenant and increasing receipt times within 31 days at microsecond precision")
	}
	return nil
}

// ExportWindow streams a single statement snapshot ordered by receipt time.
// NULL rows count unresolved receipts without fetching their payloads.
// Exporting never removes a receipt or changes its deduplication key.
func ExportWindow(ctx context.Context, db *sql.DB, tenant string, from, to time.Time, out io.Writer) (ArchiveStats, error) {
	var stats ArchiveStats
	if err := ValidateExportWindow(tenant, from, to); err != nil {
		return stats, err
	}
	rows, err := db.QueryContext(ctx, `SELECT CASE WHEN tdengine_written AND tdengine_rejection IS NULL AND compensation_until IS NULL
 THEN `+archiveJSON+` END
 FROM telemetry_records WHERE tenant_id=$1 AND received_at >= $2 AND received_at < $3 ORDER BY received_at,id`, tenant, from, to)
	if err != nil {
		return stats, err
	}
	defer rows.Close()
	for rows.Next() {
		var line []byte
		if err := rows.Scan(&line); err != nil {
			return stats, err
		}
		if line == nil {
			stats.Skipped++
			continue
		}
		if _, err := out.Write(append(line, '\n')); err != nil {
			return stats, err
		}
		stats.Exported++
	}
	return stats, rows.Err()
}

type ArchiveSource interface {
	Restore(context.Context, string, io.Writer) error
}

// RestoreArchive publishes a new file only after verifying the catalog digest.
// A failed download must neither expose partial data nor overwrite a prior restore.
func RestoreArchive(ctx context.Context, db *sql.DB, store ArchiveSource, tenant, key, out string) error {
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

// Keys sort by UTC receipt day then immutable digest. Page by key so late
// batches never displace an entry from the next page.
func ListArchives(ctx context.Context, db *sql.DB, tenant, after string) ([]readmodel.ArchiveEntry, error) {
	rows, err := db.QueryContext(ctx, `SELECT object_key,sha256,samples,bytes,first_at,last_at,verified_at
 FROM telemetry_archives WHERE tenant_id=$1 AND ($2='' OR object_key<$2) ORDER BY object_key DESC LIMIT 51`, tenant, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []readmodel.ArchiveEntry
	for rows.Next() {
		var a readmodel.ArchiveEntry
		if err = rows.Scan(&a.Key, &a.SHA256, &a.Samples, &a.Bytes, &a.First, &a.Last, &a.Verified); err != nil {
			return nil, err
		}
		items = append(items, a)
	}
	return items, rows.Err()
}

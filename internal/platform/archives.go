package platform

import (
	"context"
	"time"
)

type ArchiveEntry struct {
	Key, SHA256           string
	Samples, Bytes        int64
	First, Last, Verified time.Time
}

// Keys sort by UTC receipt day then immutable digest. Page by key so late
// batches never displace an entry from the next page.
func (s *PostgresStore) ListTelemetryArchives(ctx context.Context, tenant, after string) ([]ArchiveEntry, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT object_key,sha256,samples,bytes,first_at,last_at,verified_at
 FROM telemetry_archives WHERE tenant_id=$1 AND ($2='' OR object_key<$2) ORDER BY object_key DESC LIMIT 51`, tenant, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []ArchiveEntry
	for rows.Next() {
		var a ArchiveEntry
		if err = rows.Scan(&a.Key, &a.SHA256, &a.Samples, &a.Bytes, &a.First, &a.Last, &a.Verified); err != nil {
			return nil, err
		}
		items = append(items, a)
	}
	return items, rows.Err()
}

package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	"iot/internal/objectstore"
	telemetrypg "iot/internal/telemetry/postgres"
)

// Exercise the real archive path against the same disposable database as
// live traffic. Seed before starting the clock, never during measurement.
func withArchive(ctx context.Context, pg *sql.DB, run func() error) error {
	if os.Getenv("S3_ENDPOINT") != "http://archive-store:8333" || os.Getenv("S3_ARCHIVE_BUCKET") != "iot-telemetry-archive" {
		return errors.New("archive load requires the isolated Compose bucket")
	}
	sink, err := objectstore.OpenArchive()
	if err != nil {
		return err
	}
	if err = sink.Bootstrap(ctx); err != nil {
		return err
	}
	for _, tenant := range []string{"archive-a", "archive-b", "archive-c"} {
		if _, err = pg.ExecContext(ctx, `INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,payload,received_at,tdengine_written)
  SELECT $1,'d','old-'||i,1,'telemetry','1',jsonb_build_object('soc',i%100,'data',repeat(md5(i::text),256)),
  statement_timestamp()-interval '960 hours',true FROM generate_series(1,10000) i`, tenant); err != nil {
			return err
		}
	}
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		// Spread verified batches across the run rather than draining the fixture
		// during connection warm-up. One tenant's page hits the byte limit first.
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for n := 1; n <= 30; n++ {
			select {
			case <-work.Done():
				finished <- work.Err()
				return
			case <-ticker.C:
			}
			started := time.Now()
			count, err := telemetrypg.ArchiveBatch(work, pg, sink, 30)
			if err != nil {
				finished <- err
				return
			}
			if count == 0 {
				finished <- nil
				return
			}
			fmt.Printf("archive batch=%d samples=%d duration=%v\n", n, count, time.Since(started))
		}
		finished <- errors.New("archive exceeded the batch budget")
	}()
	loadErr := run()
	cancel()
	if err = <-finished; err != nil {
		return errors.Join(loadErr, err)
	}
	var tenants, archived, receipts, left int
	err = pg.QueryRowContext(ctx, `SELECT count(DISTINCT tenant_id),coalesce(sum(samples),0),
 (SELECT count(*) FROM telemetry_receipts WHERE tenant_id LIKE 'archive-%' AND archived_at IS NOT NULL),
 (SELECT count(*) FROM telemetry_records WHERE tenant_id LIKE 'archive-%')
 FROM telemetry_archives WHERE tenant_id LIKE 'archive-%'`).Scan(&tenants, &archived, &receipts, &left)
	if err != nil {
		return errors.Join(loadErr, err)
	}
	fmt.Printf("archive tenants=%d samples=%d verified_receipts=%d remaining=%d\n", tenants, archived, receipts, left)
	if tenants != 3 || archived != 30000 || receipts != archived || left != 0 {
		return errors.Join(loadErr, errors.New("archive reconciliation failed"))
	}
	return loadErr
}

package pipeline

import (
	"testing"
	"time"

	telemetrypg "iot/internal/telemetry/postgres"
)

// One operation is one full verified object. Use a fixed batch count so the
// source backlog, including the time spent preparing it, stays bounded.
func BenchmarkArchiveDuringWrites(b *testing.B) {
	if b.N > 100 {
		b.Fatal("use a fixed -benchtime between 1x and 100x")
	}
	s := isolatedPostgresStore(b)
	sink := testArchiveStore(b)
	ctx := b.Context()
	const batch = 10000
	const insert = `INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at,payload,tdengine_written)
 SELECT 't','d',$1::text||i,1,'telemetry','1',$2::timestamptz,jsonb_build_object('soc',i%100),true
 FROM generate_series($3::int,$4::int) i`
	old := time.Now().UTC().AddDate(0, 0, -40)
	for i := 0; i < b.N; i++ {
		if _, err := s.db.ExecContext(ctx, insert, "old-", old, i*batch+1, (i+1)*batch); err != nil {
			b.Fatal(err)
		}
	}
	stop := make(chan struct{})
	done := make(chan error, 1)
	live := 0
	b.ResetTimer()
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			if _, err := s.db.ExecContext(ctx, insert, "live-", time.Now(), live+1, live+250); err != nil {
				done <- err
				return
			}
			live += 250
			select {
			case <-stop:
				done <- nil
				return
			case <-ticker.C:
			}
		}
	}()
	removed := 0
	var archiveErr error
	for i := 0; i < b.N; i++ {
		n, err := telemetrypg.ArchiveBatch(ctx, s.db, sink, 30)
		removed += n
		if err != nil {
			archiveErr = err
			break
		}
	}
	close(stop)
	writeErr := <-done
	b.StopTimer()
	if archiveErr != nil || writeErr != nil || removed != batch*b.N {
		b.Fatalf("removed=%d archive=%v write=%v", removed, archiveErr, writeErr)
	}
	var kept, marked int
	if err := s.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM telemetry_records WHERE msg_id LIKE 'live-%'),
 (SELECT count(*) FROM telemetry_receipts WHERE archived_at IS NOT NULL)`).Scan(&kept, &marked); err != nil || kept != live || marked != removed {
		b.Fatalf("kept=%d live=%d marked=%d removed=%d err=%v", kept, live, marked, removed, err)
	}
	b.ReportMetric(float64(removed)/b.Elapsed().Seconds(), "archived/s")
	b.ReportMetric(float64(live)/b.Elapsed().Seconds(), "inserted/s")
}

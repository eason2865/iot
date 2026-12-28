package pipeline

import (
	"context"
	"database/sql"
	"encoding/base64"
	"math/rand"
	"os"
	"testing"
	"time"

	"iot/internal/telemetry/archive"
	telemetrypg "iot/internal/telemetry/postgres"
)

// One operation is one full verified object. Use a fixed batch count so the
// source backlog, including the time spent preparing it, stays bounded.
func BenchmarkArchiveDuringWrites(b *testing.B) {
	if os.Getenv("ARCHIVE_WORKLOAD") != "" {
		b.Run("8KiB", func(b *testing.B) { benchmarkArchive(b, true) })
		return
	}
	b.Run("soc", func(b *testing.B) { benchmarkArchive(b, false) })
	b.Run("8KiB", func(b *testing.B) { benchmarkArchive(b, true) })
}

func benchmarkArchive(b *testing.B, large bool) {
	if b.N > 100 {
		b.Fatal("use a fixed -benchtime between 1x and 100x")
	}
	mode := os.Getenv("ARCHIVE_WORKLOAD")
	switch mode {
	case "", "mixed", "write", "archive":
	default:
		b.Fatalf("unknown archive workload %q", mode)
	}
	s := isolatedPostgresStore(b)
	sink := &timedSink{Sink: testArchiveStore(b)}
	ctx := b.Context()
	batch := 10000
	if large {
		batch = 4000
	}
	seed := archiveWriter{db: s.db, random: rand.New(rand.NewSource(1)), large: large}
	old := time.Now().UTC().AddDate(0, 0, -40)
	for i := 0; i < b.N*batch; i += 250 {
		if err := seed.insert(ctx, "old-", old, i); err != nil {
			b.Fatal(err)
		}
	}
	stop := make(chan struct{})
	done := make(chan error, 1)
	var walStart string
	if err := s.db.QueryRowContext(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&walStart); err != nil {
		b.Fatal(err)
	}
	var maxLag, maxInsert, commit time.Duration
	live := 0
	b.ResetTimer()
	go func() {
		if mode == "archive" {
			done <- nil
			return
		}
		// Keep the schedule anchored even if an insert takes more than one tick.
		next := time.Now()
		for {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			started := time.Now()
			maxLag = max(maxLag, started.Sub(next))
			if err := seed.insert(ctx, "live-", started, live); err != nil {
				done <- err
				return
			}
			maxInsert = max(maxInsert, time.Since(started))
			live += 250
			next = next.Add(100 * time.Millisecond)
			select {
			case <-stop:
				done <- nil
				return
			case <-time.After(max(0, time.Until(next))):
			}
		}
	}()
	removed := 0
	var archiveErr error
	// Use an equal preloaded backlog and a nominal 2,500 rows/s time
	// budget for write-only runs. Keep counting actual completions.
	if mode == "write" {
		time.Sleep(time.Duration(b.N*batch) * time.Second / 2500)
	}
	for i := 0; mode != "write" && i < b.N; i++ {
		n, err := telemetrypg.ArchiveBatch(ctx, s.db, sink, 30)
		commit += time.Since(sink.verified)
		if n == 0 && err == nil {
			b.Error("premature end of backlog")
			break
		}
		removed += n
		if err != nil {
			archiveErr = err
			break
		}
	}
	close(stop)
	writeErr := <-done
	b.StopTimer()
	if archiveErr != nil || writeErr != nil || (mode != "write" && removed <= 0) || (!large && removed != batch*b.N) {
		b.Fatalf("removed=%d archive=%v write=%v", removed, archiveErr, writeErr)
	}
	var wal float64
	if err := s.db.QueryRowContext(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)", walStart).Scan(&wal); err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(wal/(1<<20)/b.Elapsed().Seconds(), "WAL-MiB/s")
	b.ReportMetric(maxLag.Seconds()*1000, "max-lag-ms")
	b.ReportMetric(maxInsert.Seconds()*1000, "max-insert-ms")
	b.ReportMetric(sink.elapsed.Seconds()*1000/float64(b.N), "object-ms/batch")
	b.ReportMetric(commit.Seconds()*1000/float64(b.N), "finalize-ms/batch")
	b.ReportMetric(float64(live), "live")
	b.ReportMetric(float64(removed), "removed")
	var kept, marked, remaining int
	if err := s.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM telemetry_records WHERE msg_id LIKE 'live-%'),
 (SELECT count(*) FROM telemetry_receipts WHERE archived_at IS NOT NULL),
 (SELECT count(*) FROM telemetry_records WHERE msg_id LIKE 'old-%')`).Scan(&kept, &marked, &remaining); err != nil || kept != live || marked != removed || remaining+removed != batch*b.N {
		b.Fatalf("kept=%d live=%d marked=%d removed=%d err=%v", kept, live, marked, removed, err)
	}
	var stored int64
	if err := s.db.QueryRowContext(ctx, "SELECT coalesce(sum(bytes),0) FROM telemetry_archives").Scan(&stored); err != nil {
		b.Fatal(err)
	}
	if removed > 0 {
		b.ReportMetric(float64(stored)/float64(removed), "stored-B/sample")
	}
	b.ReportMetric(float64(removed)/b.Elapsed().Seconds(), "archived/s")
	b.ReportMetric(float64(live)/b.Elapsed().Seconds(), "inserted/s")
}

// Upload and verification run outside the final PostgreSQL transaction.
type timedSink struct {
	archive.Sink
	verified time.Time
	elapsed  time.Duration
}

func (s *timedSink) Archive(ctx context.Context, key string, f *os.File, hash string, size int64) error {
	start := time.Now()
	err := s.Sink.Archive(ctx, key, f, hash, size)
	s.verified = time.Now()
	s.elapsed += s.verified.Sub(start)
	return err
}

type archiveWriter struct {
	db     *sql.DB
	random *rand.Rand
	large  bool
}

// 250 distinct payloads per insert. Adjacent objects should not benefit from
// the artificial compression of a repeated token in the mixed smoke fixture.
func (w *archiveWriter) insert(ctx context.Context, prefix string, at time.Time, offset int) error {
	const head = `INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at,payload,tdengine_written)
 SELECT 't','d',$1::text||i,1,'telemetry','1',$2::timestamptz,`
	if !w.large {
		_, err := w.db.ExecContext(ctx, head+`jsonb_build_object('soc',i%100),true FROM generate_series($3::int,$4::int) i`, prefix, at, offset+1, offset+250)
		return err
	}
	data := make([]string, 250)
	buf := make([]byte, 6144)
	for i := range data {
		_, _ = w.random.Read(buf)
		data[i] = base64.StdEncoding.EncodeToString(buf)
	}
	_, err := w.db.ExecContext(ctx, head+`jsonb_build_object('soc',i%100,'data',v),true
 FROM (SELECT v,n+$3::bigint AS i FROM unnest($4::text[]) WITH ORDINALITY AS a(v,n)) t`, prefix, at, offset, data)
	return err
}

package pipeline

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"iot/internal/telemetry/application"
	telemetrypg "iot/internal/telemetry/postgres"
)

const (
	archiveTargetRate     = 2500
	archiveInsertRows     = 250
	archiveInsertInterval = time.Second * archiveInsertRows / archiveTargetRate
)

func archiveWriteRate(rows int, elapsed time.Duration) float64 {
	return float64(rows) / elapsed.Seconds()
}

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

// These are cluster-wide cumulative counters. Use a disposable instance.
// Timing and statistics flushes can lag, so only reconciled rows and wall
// time determine whether the benchmark passes.
type archiveIO struct {
	requested, fpiBytes, initBytes int64
	initMS, writeMS, syncMS        float64
}

func readArchiveIO(b *testing.B, db *sql.DB) archiveIO {
	b.Helper()
	var v archiveIO
	err := db.QueryRowContext(b.Context(), `SELECT num_requested, wal_fpi_bytes,
 sum(write_bytes) FILTER (WHERE context='init'),
 sum(io.write_time + fsync_time) FILTER (WHERE context='init'),
 sum(io.write_time) FILTER (WHERE context='normal'),
 sum(fsync_time) FILTER (WHERE context='normal')
 FROM pg_stat_io io CROSS JOIN pg_stat_checkpointer CROSS JOIN pg_stat_wal
 WHERE object='wal' GROUP BY num_requested, wal_fpi_bytes`).Scan(&v.requested, &v.fpiBytes, &v.initBytes, &v.initMS, &v.writeMS, &v.syncMS)
	if err != nil {
		b.Fatal(err)
	}
	return v
}

func (v archiveIO) delta(prev archiveIO) map[string]float64 {
	return map[string]float64{
		"requested-checkpoints": float64(v.requested - prev.requested),
		"WAL-FPI-MiB":           float64(v.fpiBytes-prev.fpiBytes) / (1 << 20),
		"WAL-init-MiB":          float64(v.initBytes-prev.initBytes) / (1 << 20),
		"WAL-init-ms":           v.initMS - prev.initMS,
		"WAL-write-ms":          v.writeMS - prev.writeMS,
		"WAL-sync-ms":           v.syncMS - prev.syncMS,
	}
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
	writers := 1
	if value := os.Getenv("ARCHIVE_WRITERS"); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil || n < 1 || n > 4 {
			b.Fatal("ARCHIVE_WRITERS must be 1..4")
		}
		writers = n
	}
	if mode == "archive" {
		writers = 0
	}
	limits := application.Limits{Batches: b.N}
	if value := os.Getenv("ARCHIVE_MIB_PER_SECOND"); value != "" {
		rate, err := strconv.Atoi(value)
		if err != nil || rate < 0 || mode == "write" && rate > 0 {
			b.Fatal("ARCHIVE_MIB_PER_SECOND requires a nonnegative integer and archive work")
		}
		limits.MiBPerSecond = rate
	}
	s := isolatedPostgresStore(b)
	sink := testArchiveStore(b)
	ctx := b.Context()
	batch := 10000
	if large {
		batch = 4000
	}
	seed := archiveWriter{db: s.db, random: rand.New(rand.NewSource(1)), large: large}
	old := time.Now().UTC().AddDate(0, 0, -40)
	for i := 0; i < b.N*batch; i += archiveInsertRows {
		if err := seed.insert(ctx, "old-", old, i); err != nil {
			b.Fatal(err)
		}
	}
	var next func(context.Context) (application.Batch, error)
	if mode != "write" {
		run, err := telemetrypg.BeginArchive(ctx, s.db)
		if err != nil {
			b.Fatal(err)
		}
		defer run.Release(ctx)
		next = run.Batches(sink, 30, limits)
	}
	ioStart := readArchiveIO(b, s.db)
	var walStart string
	if err := s.db.QueryRowContext(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&walStart); err != nil {
		b.Fatal(err)
	}
	var read, encode, object, commit, paced time.Duration
	b.ResetTimer()
	finishWrites := seed.start(ctx, writers)
	removed, prefetched := 0, 0
	var archiveErr error
	// Use an equal preloaded backlog and a nominal 2,500 rows/s time
	// budget for write-only runs. Keep counting actual completions.
	if mode == "write" {
		time.Sleep(time.Duration(b.N*batch) * time.Second / archiveTargetRate)
	}
	for i := 0; mode != "write" && i < b.N; i++ {
		started := time.Now()
		batch, err := next(ctx)
		n := batch.Samples
		if n > 0 && err == nil {
			if batch.Prefetched {
				prefetched++
			}
			read += batch.ReadTime
			encode += batch.EncodeTime
			object += batch.ObjectTime
			commit += batch.CommitTime
		}
		if n == 0 && err == nil {
			b.Error("premature end of backlog")
			break
		}
		removed += n
		if err != nil {
			archiveErr = err
			break
		}
		if i+1 < b.N && limits.MiBPerSecond > 0 {
			wait := time.Now()
			if archiveErr = limits.Wait(ctx, started, batch.RawBytes); archiveErr != nil {
				break
			}
			paced += time.Since(wait)
		}
	}
	writes := finishWrites()
	b.StopTimer()
	live := len(writes.durations) * archiveInsertRows
	if archiveErr != nil || writes.err != nil || (writers > 0 && live == 0) || (mode != "write" && removed <= 0) || (!large && removed != batch*b.N) {
		b.Fatalf("removed=%d archive=%v write=%v", removed, archiveErr, writes.err)
	}
	var wal float64
	if err := s.db.QueryRowContext(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)", walStart).Scan(&wal); err != nil {
		b.Fatal(err)
	}
	ioDelta := readArchiveIO(b, s.db).delta(ioStart)
	for name, value := range ioDelta {
		b.ReportMetric(value, name)
	}
	b.ReportMetric(wal/(1<<20)/b.Elapsed().Seconds(), "WAL-MiB/s")
	b.ReportMetric(float64(writers), "writers")
	p95 := writes.report(b)
	b.ReportMetric(paced.Seconds(), "paced-s")
	b.ReportMetric(float64(limits.MiBPerSecond), "limit-MiB/s")
	if mode == "mixed" {
		b.ReportMetric(float64(live-removed)/b.Elapsed().Seconds(), "net-rows/s")
	}
	b.ReportMetric(read.Seconds()*1000/float64(b.N), "read-ms/batch")
	b.ReportMetric(encode.Seconds()*1000/float64(b.N), "encode-ms/batch")
	b.ReportMetric(object.Seconds()*1000/float64(b.N), "object-ms/batch")
	b.ReportMetric(commit.Seconds()*1000/float64(b.N), "finalize-ms/batch")
	b.ReportMetric(float64(live), "live")
	b.ReportMetric(float64(removed), "removed")
	b.ReportMetric(float64(prefetched), "prefetched")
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
	rate := archiveWriteRate(live, b.Elapsed())
	b.ReportMetric(rate, "inserted/s")
	// Go warms up with one iteration. Judge only the requested run, after
	// reconciliation and before any rounding in the benchmark report.
	if os.Getenv("ARCHIVE_REQUIRE_RATE") == "1" && strconv.Itoa(b.N) == os.Getenv("ARCHIVE_BATCHES") {
		if err := checkArchiveRate(mode, live, removed, b.Elapsed()); err != nil {
			// Go omits ReportMetric output for failed benchmarks.
			b.Logf("PostgreSQL I/O changes: %v", ioDelta)
			b.Fatalf("verified %d live rows and %d archived rows in %s, max lag %s, p95 insert %s, read=%v prefetched=%d encode=%v object=%v finalize=%v stored=%d B WAL=%.2f MiB/s: %v",
				live, removed, b.Elapsed(), writes.lag, p95, read, prefetched, encode, object, commit, stored, wal/(1<<20)/b.Elapsed().Seconds(), err)
		}
	}
}

func checkArchiveRate(mode string, live, removed int, elapsed time.Duration) error {
	if rate := archiveWriteRate(live, elapsed); rate < archiveTargetRate {
		return fmt.Errorf("%.6f inserts/s below %d", rate, archiveTargetRate)
	}
	if mode == "mixed" && removed < live {
		return fmt.Errorf("archive fell behind by %d rows", live-removed)
	}
	return nil
}

type archiveWriter struct {
	db     *sql.DB
	random *rand.Rand
	large  bool
}

type archiveWrites struct {
	lag       time.Duration
	durations []time.Duration
	err       error
}

func (seed archiveWriter) start(ctx context.Context, writers int) func() archiveWrites {
	stop := make(chan struct{})
	done := make(chan archiveWrites, writers)
	start := time.Now()
	jobs := make(chan int)
	if writers > 0 {
		go scheduleArchiveWrites(stop, start, jobs)
	}
	for lane := range writers {
		writer := seed
		if lane != 0 {
			writer.random = rand.New(rand.NewSource(int64(lane + 1)))
		}
		go func() {
			done <- writer.run(ctx, start, jobs)
		}()
	}
	return func() archiveWrites {
		close(stop)
		var all archiveWrites
		for range writers {
			r := <-done
			all.lag = max(all.lag, r.lag)
			all.durations = append(all.durations, r.durations...)
			all.err = errors.Join(all.err, r.err)
		}
		return all
	}
}

func (w archiveWrites) report(b *testing.B) time.Duration {
	b.ReportMetric(w.lag.Seconds()*1000, "max-lag-ms")
	if n := len(w.durations); n > 0 {
		slices.Sort(w.durations)
		p95 := w.durations[(95*n-1)/100]
		b.ReportMetric(w.durations[n-1].Seconds()*1000, "max-insert-ms")
		b.ReportMetric(p95.Seconds()*1000, "p95-insert-ms")
		slow := 0
		for _, d := range w.durations {
			if d > archiveInsertInterval {
				slow++
			}
		}
		b.ReportMetric(float64(slow), "over-interval")
		return p95
	}
	return 0
}

// Offer one batch per tick, regardless of writer count. Backpressure
// delays the next dispatch without skipping IDs or queueing extra work.
func scheduleArchiveWrites(stop <-chan struct{}, start time.Time, jobs chan<- int) {
	defer close(jobs)
	for i := 0; ; i++ {
		select {
		case <-stop:
			return
		default:
		}
		if delay := time.Until(start.Add(time.Duration(i) * archiveInsertInterval)); delay > 0 {
			select {
			case <-stop:
				return
			case <-time.After(delay):
			}
		}
		select {
		case <-stop:
			return
		case jobs <- i:
		}
	}
}

func (w *archiveWriter) run(ctx context.Context, start time.Time, jobs <-chan int) archiveWrites {
	var out archiveWrites
	for i := range jobs {
		next := start.Add(time.Duration(i) * archiveInsertInterval)
		started := time.Now()
		out.lag = max(out.lag, started.Sub(next))
		if err := w.insert(ctx, "live-", started, i*archiveInsertRows); err != nil {
			out.err = err
			return out
		}
		out.durations = append(out.durations, time.Since(started))
	}
	return out
}

// 250 distinct payloads per insert. Adjacent objects should not benefit from
// the artificial compression of a repeated token in the mixed smoke fixture.
func (w *archiveWriter) insert(ctx context.Context, prefix string, at time.Time, offset int) error {
	const head = `INSERT INTO telemetry_records(tenant_id,device_id,msg_id,ts,type,version,received_at,payload,tdengine_written)
 SELECT 't','d',$1::text||i,1,'telemetry','1',$2::timestamptz,`
	if !w.large {
		_, err := w.db.ExecContext(ctx, head+`jsonb_build_object('soc',i%100),true FROM generate_series($3::int,$4::int) i`, prefix, at, offset+1, offset+archiveInsertRows)
		return err
	}
	data := make([]string, archiveInsertRows)
	buf := make([]byte, 6144)
	for i := range data {
		_, _ = w.random.Read(buf)
		data[i] = base64.StdEncoding.EncodeToString(buf)
	}
	_, err := w.db.ExecContext(ctx, head+`jsonb_build_object('soc',i%100,'data',v),true
 FROM (SELECT v,n+$3::bigint AS i FROM unnest($4::text[]) WITH ORDINALITY AS a(v,n)) t`, prefix, at, offset, data)
	return err
}

func TestArchiveWriteRate(t *testing.T) {
	for _, tc := range []struct {
		elapsed time.Duration
		ok      bool
	}{
		{time.Second, true},
		{time.Second - time.Millisecond, true},
		{time.Second + time.Microsecond, false}, // rounds to 2500 at display precision
	} {
		if got := archiveWriteRate(2500, tc.elapsed); (got >= archiveTargetRate) != tc.ok {
			t.Errorf("elapsed=%v rate=%f", tc.elapsed, got)
		}
	}
}

func TestMixedArchiveRateRequiresBothFlows(t *testing.T) {
	for _, tc := range []struct {
		mode          string
		live, removed int
		pass          bool
	}{
		{"mixed", 2500, 2500, true},
		{"mixed", 2500, 2501, true},
		{"mixed", 2501, 2500, false},
		{"mixed", 2499, 2500, false},
		{"write", 2500, 0, true},
	} {
		if err := checkArchiveRate(tc.mode, tc.live, tc.removed, time.Second); (err == nil) != tc.pass {
			t.Fatalf("%+v: %v", tc, err)
		}
	}
}

func TestArchiveScheduleCatchesUpWithoutSkippingBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stop := make(chan struct{})
		jobs := make(chan int)
		start := time.Now()
		go scheduleArchiveWrites(stop, start, jobs)
		// No available writer for the first three ticks.
		time.Sleep(250 * time.Millisecond)
		for want := 0; want < 4; want++ {
			got, ok := <-jobs
			if !ok || got != want {
				t.Fatalf("batch=%d open=%v want=%d", got, ok, want)
			}
			if elapsed := time.Since(start); elapsed != max(250*time.Millisecond, time.Duration(want)*100*time.Millisecond) {
				t.Fatalf("batch=%d elapsed=%s", got, elapsed)
			}
		}
		close(stop)
		if _, ok := <-jobs; ok {
			t.Fatal("scheduled after stop")
		}
	})
}

package application

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"iot/internal/telemetry/archive"
)

// Limits applies to a single archive run. Zero MiBPerSecond leaves
// throughput unrestricted. The first page may burst up to the page budget.
type Limits struct {
	Batches      int
	MiBPerSecond int
}

type Batch struct {
	Prefetched bool
	Samples    int
	RawBytes   int
	ReadTime   time.Duration
	EncodeTime time.Duration
	ObjectTime time.Duration
	CommitTime time.Duration
}

// Only time the sink call as remote I/O. Local compression, hashing and
// temporary file cleanup belong to encoding, not to the database commit.
type timedSink struct {
	archive.Sink
	elapsed time.Duration
}

func (s *timedSink) Archive(ctx context.Context, key string, f *os.File, hash string, size int64) error {
	start := time.Now()
	err := s.Sink.Archive(ctx, key, f, hash, size)
	s.elapsed = time.Since(start)
	return err
}

// Wait before starting the next page, outside the commit transaction and
// next batch deadline. Slow pages do not accumulate credit for future bursts.
func (l Limits) Wait(ctx context.Context, started time.Time, rawBytes int) error {
	if l.MiBPerSecond == 0 {
		return nil
	}
	interval := time.Duration(rawBytes) * time.Second / (1 << 20) / time.Duration(l.MiBPerSecond)
	remaining := interval - time.Since(started)
	if remaining <= 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(remaining):
		return nil
	}
}

// Ship counts failed attempts against the same finite budget as successes.
// Only a durably isolated tenant failure permits progress to another batch.
func Ship(ctx context.Context, limits Limits, ship func(context.Context) (Batch, error), maintenance Maintenance, logf func(string, ...any)) error {
	if limits.MiBPerSecond < 0 || limits.Batches < 1 {
		return errors.New("invalid archive limits")
	}
	var first error
	for i := range limits.Batches {
		if err := ctx.Err(); err != nil {
			return errors.Join(first, err)
		}
		started := time.Now()
		op, cancel := context.WithTimeout(ctx, 3*time.Minute)
		batch, err := ship(op)
		cancel()
		if err != nil {
			var deferred *archive.Deferred
			if !errors.As(err, &deferred) {
				return errors.Join(first, err)
			}
			logf("%v", err)
			if first == nil {
				first = err
			}
			continue
		}
		if batch.Samples == 0 {
			break
		}
		elapsed := time.Since(started)
		logf("verified and archived %d samples elapsed=%v samples_per_second=%.2f raw_bytes=%d read=%v prefetched=%t encode=%v object=%v finalize=%v",
			batch.Samples, elapsed, float64(batch.Samples)/elapsed.Seconds(), batch.RawBytes,
			batch.ReadTime, batch.Prefetched, batch.EncodeTime, batch.ObjectTime, batch.CommitTime)
		if i+1 < limits.Batches {
			if err := limits.Wait(ctx, started, batch.RawBytes); err != nil {
				return errors.Join(first, err)
			}
		}
	}
	// A known backlog keeps the run red but does not prevent maintenance.
	// A failed query leaves the state unknown and must stop all later work.
	if err := ctx.Err(); err != nil {
		return errors.Join(first, err)
	}
	pending, err := maintenance.Pending(ctx)
	if err != nil {
		return errors.Join(first, err)
	}
	if pending > 0 && first == nil {
		first = fmt.Errorf("%d tenant(s) still awaiting archive retry", pending)
	}
	for _, step := range []func(context.Context) error{maintenance.Refresh, maintenance.Expire} {
		if err := ctx.Err(); err != nil {
			return errors.Join(first, err)
		}
		if err := step(ctx); err != nil {
			return errors.Join(first, err)
		}
	}
	return first
}

type Maintenance struct {
	Pending         func(context.Context) (int, error)
	Refresh, Expire func(context.Context) error
}

// A Page carries the operation that can commit precisely the rows that were read.
// The adapter retains the generation fence and database row versions.
type Page struct {
	Tenant   string
	First    time.Time
	Lines    [][]byte
	RawBytes int
	Commit   func(context.Context, archive.Object) error
}

type ArchiveLease interface {
	Read(context.Context, int) (Page, error)
	DeferTenant(context.Context, string, error) error
}

// ArchiveBatch never evicts before upload verification. Only explicit data
// errors permit tenant isolation. Unknown failures stop the run.
func ArchiveBatch(ctx context.Context, sink archive.Sink, days int, lease ArchiveLease) (Batch, error) {
	if days < 7 {
		return Batch{}, errors.New("raw retention must be at least 7 days")
	}
	started := time.Now()
	page, err := lease.Read(ctx, days)
	batch := Batch{Samples: len(page.Lines), RawBytes: page.RawBytes, ReadTime: time.Since(started)}
	if err == nil {
		if batch.Samples == 0 {
			return Batch{}, nil
		}
		var obj archive.Object
		timed := timedSink{Sink: sink}
		started = time.Now()
		obj, err = archive.Upload(ctx, &timed, page.Tenant, page.First, page.Lines)
		batch.ObjectTime = timed.elapsed
		batch.EncodeTime = time.Since(started) - timed.elapsed
		page.Lines = nil
		if err == nil {
			err = ctx.Err()
		}
		if err == nil {
			started = time.Now()
			err = page.Commit(ctx, obj)
			batch.CommitTime = time.Since(started)
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return Batch{}, ctx.Err()
		}
		if page.Tenant == "" || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, archive.ErrTenantData) {
			return Batch{}, err
		}
		cleanup, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return Batch{}, lease.DeferTenant(cleanup, page.Tenant, err)
	}
	return batch, nil
}

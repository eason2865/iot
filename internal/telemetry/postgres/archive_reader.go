package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"iot/internal/telemetry/application"
	"iot/internal/telemetry/archive"
)

// Only the next page is speculative. Upload, verification and fenced commit
// stay serial. A paced run must not read its next page before the wait.
type archiveReader struct {
	*ArchiveRun
	remaining int
	cached    archiveBatch
	reading   <-chan archiveBatch
	hit       bool
}

// Batches returns the sequential step used by both the job and its benchmark.
// No background work survives a step, including cancellation or tenant deferral.
func (l *ArchiveRun) Batches(sink archive.Sink, days int, limits application.Limits) func(context.Context) (application.Batch, error) {
	r := archiveReader{ArchiveRun: l}
	if limits.MiBPerSecond == 0 {
		r.remaining = limits.Batches
	}
	return func(ctx context.Context) (application.Batch, error) {
		if err := l.renew(ctx); err != nil {
			return application.Batch{}, err
		}
		r.remaining--
		op, cancel := context.WithCancel(ctx)
		defer cancel()
		batch, err := application.ArchiveBatch(op, sink, days, &r)
		if r.reading != nil {
			if err != nil {
				cancel()
			}
			wait := time.Now()
			next := <-r.reading
			r.reading = nil
			if err == nil {
				// Attribute only non-overlapping read time to the foreground.
				batch.ReadTime += time.Since(wait)
				r.cached = next
			}
		}
		batch.Prefetched = err == nil && r.hit
		return batch, err
	}
}

func (r *archiveReader) Read(ctx context.Context, days int) (application.Page, error) {
	started := time.Now()
	cached := r.cached
	r.cached = archiveBatch{}
	r.hit = false
	head, err := archiveHead(ctx, r.db, days)
	if errors.Is(err, sql.ErrNoRows) {
		return application.Page{}, nil
	}
	if err != nil {
		return application.Page{}, err
	}
	batch := cached
	if len(cached.ids) > 0 && cached.tenant == head.tenant && cached.times[0].Equal(head.stamp) && cached.ids[0] == head.id {
		r.hit = true
	} else {
		batch, err = readArchiveBatch(ctx, r.db, days, head)
		if err != nil && tenantDataError(err) {
			return application.Page{Tenant: head.tenant}, errors.Join(archive.ErrTenantData, err)
		}
		if err != nil || len(batch.ids) == 0 {
			return application.Page{}, err
		}
	}
	if batch.next != nil && r.remaining > 0 {
		ready := make(chan archiveBatch, 1)
		r.reading = ready
		go func(cursor archiveCursor) {
			// A speculative error never evicts or quarantines anything.
			// The normal read on the next step handles it under a fresh lease.
			next, err := readArchiveBatch(ctx, r.db, days, cursor)
			if err != nil {
				next = archiveBatch{}
			}
			ready <- next
		}(*batch.next)
	}
	lines := batch.lines
	batch.lines = nil
	return application.Page{Tenant: batch.tenant, First: batch.times[0], Lines: lines, RawBytes: batch.rawBytes, Commit: func(ctx context.Context, obj archive.Object) error {
		return batch.finalize(ctx, r.db, r.generation, started, obj)
	}}, nil
}

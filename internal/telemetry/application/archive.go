package application

import (
	"context"
	"errors"
	"time"

	"iot/internal/telemetry/archive"
)

// Ship counts failed attempts against the same finite budget as successes.
// Only a durably isolated tenant failure permits progress to another batch.
func Ship(ctx context.Context, batches int, ship func(context.Context) (int, error), logf func(string, ...any)) error {
	var first error
	for range batches {
		if err := ctx.Err(); err != nil {
			return errors.Join(first, err)
		}
		started := time.Now()
		op, cancel := context.WithTimeout(ctx, 3*time.Minute)
		n, err := ship(op)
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
		if n == 0 {
			break
		}
		elapsed := time.Since(started)
		logf("verified and archived %d samples elapsed=%v samples_per_second=%.2f", n, elapsed, float64(n)/elapsed.Seconds())
	}
	return first
}

// A Page carries the operation that can commit precisely the rows that were read.
// The adapter retains the generation fence and database row versions.
type Page struct {
	Tenant string
	First  time.Time
	Lines  [][]byte
	Commit func(context.Context, archive.Object) error
}

type ArchiveLease interface {
	Read(context.Context, int) (Page, error)
	DeferTenant(context.Context, string, error) error
	Release(context.Context)
}

// ArchiveBatch never evicts before upload verification. Only explicit data
// errors permit tenant isolation. Unknown failures stop the run.
func ArchiveBatch(ctx context.Context, sink archive.Sink, days int, acquire func(context.Context) (ArchiveLease, error)) (int, error) {
	if days < 7 {
		return 0, errors.New("raw retention must be at least 7 days")
	}
	lease, err := acquire(ctx)
	if err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			lease.Release(cleanup)
		}
	}()
	page, err := lease.Read(ctx, days)
	count := len(page.Lines)
	if err == nil {
		if count == 0 {
			return 0, nil
		}
		var obj archive.Object
		obj, err = archive.Upload(ctx, sink, page.Tenant, page.First, page.Lines)
		page.Lines = nil
		if err == nil {
			err = ctx.Err()
		}
		if err == nil {
			err = page.Commit(ctx, obj)
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if page.Tenant == "" || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, archive.ErrTenantData) {
			return 0, err
		}
		cleanup, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return 0, lease.DeferTenant(cleanup, page.Tenant, err)
	}
	committed = true
	return count, nil
}

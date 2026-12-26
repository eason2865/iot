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

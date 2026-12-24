package telemetry

import (
	"context"
	"errors"
)

var ErrSinkNotReady = errors.New("time-series schema is not ready")

// Sink accepts idempotent writes. Only a nonempty rejection reason permits
// quarantine. A transient failure keeps the durable receipt pending.
type Sink interface {
	SchemaPending() bool
	Prepare(context.Context) error
	WriteBatch(context.Context, []Record) error
	RejectionReason(error) string
}

package pipeline

import (
	"context"
	"errors"
)

// A driver may report context.Canceled when its statement deadline fires.
// Only retry while the caller still owns the work.
func operationTimedOut(ctx context.Context, err error) bool {
	return err != nil && ctx.Err() == nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled))
}

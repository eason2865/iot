package command

import (
	"context"
	"errors"
	"time"

	"iot/internal/contracts"
)

const DeliveryLease = 15 * time.Second

var ErrIdempotencyConflict = errors.New("idempotency key already used for a different device or payload")

// ResultStore persists the first terminal device result atomically.
type ResultStore interface {
	AckCommandResultContext(context.Context, string, string, string, contracts.CommandResult) (Record, error)
}

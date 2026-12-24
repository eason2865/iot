package telemetry

import (
	"context"
	"errors"

	"iot/internal/contracts"
)

func IsDuplicate(err error) bool { return errors.Is(err, ErrDuplicate) }

type Inbox interface {
	RecordTelemetryContext(context.Context, contracts.Envelope) (Record, error)
}

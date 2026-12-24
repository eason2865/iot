package pipeline

import (
	"context"
	"errors"

	"iot/internal/command"
	"iot/internal/telemetry"
)

// errIdentityMismatch marks a message whose envelope tenant/device identity
// does not match the MQTT topic it arrived on (identity spoofing attempt).
var errIdentityMismatch = errors.New("envelope identity does not match mqtt topic")

type MessagePublisher interface {
	PublishTelemetry(context.Context, telemetry.Record) error
	PublishCommand(context.Context, command.Record) error
}

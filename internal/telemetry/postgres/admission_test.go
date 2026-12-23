package postgres

import (
	"errors"
	"testing"
	"time"

	"iot/internal/contracts"
	"iot/internal/telemetry"
)

func TestRetryChecksOriginalTimestampBeforeWriting(t *testing.T) {
	now := time.Now().UTC()
	rec := telemetry.Record{Ts: now.Add(time.Hour).UnixMilli(), ActivationVersion: 2, ReceivedAt: now}
	result := admit(t.Context(), nil, rec, nil)
	if result.Outcome != telemetry.Invalid || !errors.Is(result.Err, contracts.ErrEnvelopeTimestampOutOfRange) {
		t.Fatal(result)
	}
}

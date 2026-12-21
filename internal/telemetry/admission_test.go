package telemetry

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"iot/internal/contracts"
)

func TestAdmissionAfterSnapshot(t *testing.T) {
	now := time.Now().UTC()
	input := Record{MsgID: "same", ActivationVersion: 2, ReceivedAt: now, Ts: now.UnixMilli()}
	receipt := input
	receipt.ActivationVersion = 1
	receipt.ReceivedAt = now.Add(-time.Minute)
	for _, tc := range []struct {
		name    string
		err     error
		want    Outcome
		version int64
	}{
		{"stored", nil, Stored, 1},
		{"duplicate", fmt.Errorf("existing: %w", ErrDuplicate), Duplicate, 1},
		{"permanent model failure", fmt.Errorf("invalid: %w", ErrRejected), Rejected, 0},
		{"invalid envelope", contracts.ErrInvalidEnvelope, Invalid, 0},
		{"changed device", ErrDeviceUnavailable, Recover, 2},
		{"transaction interrupted", context.DeadlineExceeded, Retry, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := admit(t.Context(), nil, input, func(_ context.Context, _ *sql.Tx, rec Record) (Record, error) {
				if !rec.ReceivedAt.Equal(input.ReceivedAt) || rec.ActivationVersion != input.ActivationVersion {
					t.Fatal("changed original stamp")
				}
				return receipt, tc.err
			})
			if got.Outcome != tc.want || !errors.Is(got.Err, tc.err) || got.Record.ActivationVersion != tc.version {
				t.Fatalf("admission=%+v", got)
			}
		})
	}
}

func TestRecoveryCannotBypassClockValidation(t *testing.T) {
	now := time.Now().UTC()
	rec := Record{Ts: now.Add(time.Hour).UnixMilli(), ActivationVersion: 2, ReceivedAt: now}
	for _, result := range []Admission{admit(t.Context(), nil, rec, nil), HistoryOnly(rec, context.DeadlineExceeded), HistoryOnly(rec, nil)} {
		if result.Outcome != Invalid || !errors.Is(result.Err, contracts.ErrEnvelopeTimestampOutOfRange) {
			t.Fatal(result)
		}
	}
}

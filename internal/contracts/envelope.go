package contracts

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"
)

var ErrInvalidEnvelope = errors.New("invalid envelope")

// ErrEnvelopeTimestampOutOfRange marks a telemetry timestamp that cannot be
// real: before 2000-01-01, or further ahead than the tolerated device clock
// skew. It wraps ErrInvalidEnvelope, so existing errors.Is checks and DLQ
// handling keep working while the recorded DLQ error says what was wrong.
var ErrEnvelopeTimestampOutOfRange = fmt.Errorf("%w: ts out of range", ErrInvalidEnvelope)

const (
	// minEnvelopeTsMillis is 2000-01-01T00:00:00Z in milliseconds. Besides
	// rejecting garbage, it turns the common "device sent seconds instead of
	// milliseconds" bug into an explicit rejection instead of silently writing
	// 1970 timestamps into the time-series store.
	minEnvelopeTsMillis int64 = 946684800000
	// maxEnvelopeClockSkew tolerates devices whose clock runs slightly ahead of
	// the server, without letting a badly set clock pin a device to the top of
	// every time-ordered query indefinitely.
	maxEnvelopeClockSkew = 5 * time.Minute
)

type Envelope struct {
	Backfill  bool            `json:"backfill,omitempty"`
	MsgID     string          `json:"msgId"`
	TenantID  string          `json:"tenantId"`
	DeviceID  string          `json:"deviceId"`
	Ts        int64           `json:"ts"`
	Type      string          `json:"type"`
	Version   string          `json:"version"`
	TraceID   string          `json:"traceId,omitempty"`
	ProductID string          `json:"productId,omitempty"`
	Region    string          `json:"region,omitempty"`
	Seq       int64           `json:"seq,omitempty"`
	Payload   json.RawMessage `json:"payload"`
}

// DecodeEnvelope checks structure. The caller checks clock skew against the
// ingress receipt, which may be a database timestamp or a stored DLQ timestamp.
func DecodeEnvelope(raw []byte) (Envelope, error) {
	var env Envelope
	if err := DecodeTelemetryJSON(raw, &env); err != nil {
		return Envelope{}, fmt.Errorf("%w: %v", ErrInvalidEnvelope, err)
	}
	if err := ValidateEnvelopeFields(env); err != nil {
		return Envelope{}, err
	}
	return env, nil
}

// ValidateEnvelope checks a sample at the edge, before a server receipt exists.
func ValidateEnvelope(env Envelope) error {
	if err := ValidateEnvelopeFields(env); err != nil {
		return err
	}
	return ValidateTelemetryTime(env.Ts, time.Now())
}

func ValidateEnvelopeFields(env Envelope) error {
	if err := ValidateTelemetryPayload(env.Payload); err != nil {
		return err
	}
	if env.Ts <= 0 {
		return ErrInvalidEnvelope
	}
	if env.Ts < minEnvelopeTsMillis || time.UnixMilli(env.Ts).UTC().Year() > 9999 {
		return ErrEnvelopeTimestampOutOfRange
	}
	return ValidateTelemetryFields(env)
}

// ValidateTelemetryTime also bounds timestamps to the RFC3339 cursor range.
func ValidateTelemetryTime(ts int64, received time.Time) error {
	if received.IsZero() || ts < minEnvelopeTsMillis || ts > received.Add(maxEnvelopeClockSkew).UnixMilli() || time.UnixMilli(ts).UTC().Year() > 9999 {
		return ErrEnvelopeTimestampOutOfRange
	}
	return nil
}

// Payload is required to be one JSON object, matching the published Schema.
// This stable check is also safe for persisted/Kafka records during recovery.
func ValidateTelemetryPayload(raw json.RawMessage) error {
	value := bytes.TrimSpace(raw)
	if len(value) == 0 || value[0] != '{' || !utf8.Valid(raw) || !json.Valid(raw) {
		return fmt.Errorf("%w: payload is required and must be a JSON object", ErrInvalidEnvelope)
	}
	if err := validateJSONBBudget(raw, MaxTelemetryPayloadBytes); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidEnvelope, err)
	}
	return nil
}

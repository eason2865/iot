// Package telemetry defines durable readings and recovery policy.
package telemetry

import (
	"encoding/json"
	"fmt"
	"time"

	"iot/internal/contracts"
)

type Record struct {
	CompensationUntil time.Time          `json:"-"`
	ReceiptID         int64              `json:"-"`
	ModelVersion      int                `json:"-"`
	Measurements      map[string]float64 `json:"-"`
	// Assigned by the ingress database, never supplied by a device envelope.
	ActivationVersion int64           `json:"activationVersion,omitempty"`
	Backfill          bool            `json:"backfill,omitempty"`
	MsgID             string          `json:"msgId"`
	TenantID          string          `json:"tenantId"`
	DeviceID          string          `json:"deviceId"`
	Ts                int64           `json:"ts"`
	Type              string          `json:"type"`
	Version           string          `json:"version"`
	Payload           json.RawMessage `json:"payload"`
	// Sink state comes only from the receipt. Never trust it on the wire.
	SinkState  `json:"-"`
	ReceivedAt time.Time `json:"receivedAt"`
}

type SinkState struct {
	TDengineWritten bool
	Rejection       string
	DeadLetterSent  bool
}

func (s SinkState) Pending() bool { return !s.TDengineWritten && s.Rejection == "" }

// AppliesToLiveState fences delayed records even when wall clocks disagree.
func (record Record) AppliesToLiveState(activationVersion int64) bool {
	return !record.Backfill && record.ActivationVersion == activationVersion
}

// Decode reads a Kafka record with its original server receive time.
func Decode(value []byte) (Record, error) {
	var record Record
	if err := contracts.DecodeTelemetryJSON(value, &record); err != nil {
		return Record{}, err
	}
	if err := record.ValidateRecoveryFields(); err != nil {
		return Record{}, err
	}
	if err := contracts.ValidateTelemetryPayload(record.Payload); err != nil {
		return Record{}, err
	}
	return record, nil
}

func (record Record) ValidateRecoveryFields() error {
	if record.ReceivedAt.IsZero() {
		return fmt.Errorf("%w: telemetry receivedAt is required", contracts.ErrInvalidEnvelope)
	}
	if err := contracts.ValidateTelemetryTime(record.Ts, record.ReceivedAt); err != nil {
		return err
	}
	return contracts.ValidateTelemetryFields(contracts.Envelope{TenantID: record.TenantID, DeviceID: record.DeviceID, MsgID: record.MsgID, Type: record.Type, Version: record.Version})
}

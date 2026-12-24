package command

import (
	"bytes"
	"encoding/json"
	"fmt"

	"iot/internal/contracts"
)

const DefaultTTLSeconds int32 = 300

// Creation is validated before acquiring a connection. The database supplies
// the creation instant, so retries never extend the original dispatch window.
type Creation struct {
	TenantID, DeviceID, Key string
	Payload                 json.RawMessage
	ttl                     int32
}

func NewCreation(tenant, device, key string, payload json.RawMessage, seconds *int32) (Creation, error) {
	ttl := DefaultTTLSeconds
	if seconds != nil {
		ttl = *seconds
	}
	if ttl < 1 || ttl > 86400 {
		return Creation{}, fmt.Errorf("%w: ttlSeconds must be 1..86400", contracts.ErrInvalidPayload)
	}
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	if err := ValidateInput(tenant, device, payload); err != nil {
		return Creation{}, err
	}
	if err := contracts.ValidateIdempotencyKey(key); err != nil {
		return Creation{}, err
	}
	return Creation{tenant, device, key, bytes.Clone(payload), ttl}, nil
}

func (c Creation) TTLSeconds() int32 { return c.ttl }

func (c Creation) Initial(id string) Record {
	return Record{ID: id, TenantID: c.TenantID, DeviceID: c.DeviceID, Payload: bytes.Clone(c.Payload), Status: contracts.CommandStatusCreated}
}

// Command owns the locked state for one device result. Record remains the
// query projection. Lease and deadline observations come from the same row.
type Command struct {
	record      Record
	observation Observation
}

func Restore(record Record, observation Observation) Command {
	observation.Status, observation.ExpiresAt, observation.DeadlineAt = record.Status, record.ExpiresAt, record.DeadlineAt
	return Command{cloneRecord(record), observation}
}

func (c Command) Snapshot() Record {
	return cloneRecord(c.record)
}

func cloneRecord(out Record) Record {
	out.Payload = bytes.Clone(out.Payload)
	if out.Result != nil {
		result := *out.Result
		result.Payload = bytes.Clone(result.Payload)
		out.Result = &result
	}
	return out
}

// A matching duplicate requires neither another event nor another metric.
func (c *Command) Acknowledge(tenant, device string, result contracts.CommandResult, sameResult bool) (Decision, error) {
	if c.record.TenantID != tenant || c.record.DeviceID != device {
		return Decision{}, fmt.Errorf("command %w", contracts.ErrNotFound)
	}
	if c.record.Result != nil {
		if !sameResult {
			return Decision{}, fmt.Errorf("%w: different execution result", ErrAcknowledgementConflict)
		}
		return Decision{}, nil
	}
	decision, err := c.observation.FirstResult(result.Status)
	if err != nil {
		return Decision{}, err
	}
	result.Payload = bytes.Clone(result.Payload)
	c.record.Status, c.record.UpdatedAt, c.record.Result = decision.Status, c.observation.ObservedAt.UTC(), &result
	return decision, nil
}

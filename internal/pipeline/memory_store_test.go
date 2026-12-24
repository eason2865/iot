package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"time"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/telemetry"
)

type memoryStore struct {
	mu sync.RWMutex

	tenants    map[string]device.Tenant
	devices    map[string]device.Device
	commands   map[string]command.Record
	commandSeq int64
}

func newMemoryStore() *memoryStore {
	return &memoryStore{
		tenants:  map[string]device.Tenant{},
		devices:  map[string]device.Device{},
		commands: map[string]command.Record{},
	}
}

func deviceKey(tenantID, deviceID string) string {
	return tenantID + ":" + deviceID
}

func (s *memoryStore) CreateTenant(t device.Tenant) (device.Tenant, error) {
	if err := contracts.ValidateTenantName(t.Name); err != nil {
		return device.Tenant{}, err
	}
	if !contracts.IsValidTenantID(t.ID) {
		return device.Tenant{}, contracts.ErrInvalidTopicPart
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.tenants[t.ID]; exists {
		return device.Tenant{}, fmt.Errorf("tenant %w", contracts.ErrAlreadyExists)
	}
	s.tenants[t.ID] = t
	return t, nil
}

func (s *memoryStore) CreateDevice(d device.Device) (device.Device, error) {
	if err := contracts.ValidateProductID(d.ProductID); err != nil {
		return device.Device{}, err
	}
	if err := contracts.ValidateDeviceSecret(d.Secret); err != nil {
		return device.Device{}, err
	}
	if !contracts.IsValidTenantID(d.TenantID) || !contracts.IsValidTopicPart(d.DeviceID) {
		return device.Device{}, contracts.ErrInvalidTopicPart
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.tenants[d.TenantID]; !exists {
		return device.Device{}, fmt.Errorf("tenant %w", contracts.ErrNotFound)
	}
	key := deviceKey(d.TenantID, d.DeviceID)
	if _, exists := s.devices[key]; exists {
		return device.Device{}, fmt.Errorf("device %w", contracts.ErrAlreadyExists)
	}
	d.CreatedAt = time.Now().UTC()
	s.devices[key] = d
	return d, nil
}

func (s *memoryStore) MarkTelemetryDeadLetterSent(ctx context.Context, _ telemetry.Record) error {
	return ctx.Err()
}

func (s *memoryStore) RestoreTelemetryContext(ctx context.Context, rec telemetry.Record) (telemetry.Record, error) {
	if err := ctx.Err(); err != nil {
		return telemetry.Record{}, err
	}
	if err := contracts.ValidateTelemetryPayload(rec.Payload); err != nil {
		return telemetry.Record{}, err
	}
	if rec.ReceivedAt.IsZero() {
		return telemetry.Record{}, fmt.Errorf("%w: original receive time is required", contracts.ErrInvalidEnvelope)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := deviceKey(rec.TenantID, rec.DeviceID)
	if _, exists := s.devices[key]; !exists {
		return telemetry.Record{}, fmt.Errorf("device %w", contracts.ErrNotFound)
	}
	return rec, nil
}

func (s *memoryStore) CreateCommand(tenantID, deviceID string, payload json.RawMessage) (command.Record, error) {
	if err := command.ValidateInput(tenantID, deviceID, payload); err != nil {
		return command.Record{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	key := deviceKey(tenantID, deviceID)
	if _, exists := s.devices[key]; !exists {
		return command.Record{}, fmt.Errorf("device %w", contracts.ErrNotFound)
	}
	s.commandSeq++
	id := fmt.Sprintf("cmd-%d", s.commandSeq)
	now := time.Now().UTC()
	cmd := command.Record{
		ID:        id,
		TenantID:  tenantID,
		DeviceID:  deviceID,
		Status:    contracts.CommandStatusCreated,
		Payload:   payload,
		CreatedAt: now,
		ExpiresAt: now.Add(5 * time.Minute),
		UpdatedAt: now,
	}
	cmd.Status = command.Publish.Rule().To
	cmd.DispatchAttempts = 1
	cmd.UpdatedAt = time.Now().UTC()
	s.commands[id] = cmd
	return cmd, nil
}

func (s *memoryStore) AckCommandResultContext(ctx context.Context, id, tenantID, deviceID string, input contracts.CommandResult) (command.Record, error) {
	if err := ctx.Err(); err != nil {
		return command.Record{}, err
	}
	if err := contracts.ValidateDeviceIdentity(tenantID, deviceID); err != nil {
		return command.Record{}, err
	}
	if err := contracts.ValidateCommandID(id); err != nil {
		return command.Record{}, err
	}
	result, err := contracts.NormalizeCommandResult(input)
	if err != nil {
		return command.Record{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cmd, ok := s.commands[id]
	if !ok || cmd.TenantID != tenantID || cmd.DeviceID != deviceID {
		return command.Record{}, contracts.ErrNotFound
	}
	if cmd.Result != nil {
		a, _ := json.Marshal(cmd.Result)
		b, _ := json.Marshal(result)
		var av, bv any
		_ = json.Unmarshal(a, &av)
		_ = json.Unmarshal(b, &bv)
		if !reflect.DeepEqual(av, bv) {
			return command.Record{}, command.ErrAcknowledgementConflict
		}
		return cmd, nil
	}
	now := time.Now().UTC()
	decision, err := (command.Observation{Status: cmd.Status, Attempts: cmd.DeliveryAttempt, ObservedAt: now,
		ExpiresAt: cmd.ExpiresAt, LeaseUntil: cmd.DeliveryUntil, DeadlineAt: cmd.DeadlineAt}).FirstResult(result.Status)
	if err != nil {
		return command.Record{}, err
	}
	cmd.Status = decision.Status
	cmd.UpdatedAt = now
	cmd.Result = &result
	s.commands[id] = cmd
	return cmd, nil
}

func (s *memoryStore) AdmitCommandDelivery(ctx context.Context, event command.Record, lease time.Duration) (command.Record, error) {
	if err := ctx.Err(); err != nil {
		return command.Record{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cmd, ok := s.commands[event.ID]
	knownNotice := event.DispatchAttempts > 0 && event.DispatchAttempts <= cmd.DispatchAttempts
	if !ok || cmd.TenantID != event.TenantID || cmd.DeviceID != event.DeviceID || !knownNotice || cmd.DeliveryAttempt != 0 ||
		!command.Deliver.Rule().Allows(cmd.Status) {
		return command.Record{}, contracts.ErrNotFound
	}
	cmd.DeliveryAttempt = 1
	cmd.DeliveryUntil = time.Now().Add(lease)
	s.commands[cmd.ID] = cmd
	return cmd, nil
}

func (s *memoryStore) MarkCommandSentContext(_ context.Context, attempt command.Record, ackTimeout time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cmd := s.commands[attempt.ID]
	rule := command.Deliver.Rule()
	if cmd.DeliveryAttempt > 0 && cmd.DeliveryAttempt == attempt.DeliveryAttempt && rule.Allows(cmd.Status) {
		cmd.Status, cmd.DeadlineAt = rule.To, time.Now().Add(ackTimeout)
		s.commands[cmd.ID] = cmd
	}
	return nil
}

func (s *memoryStore) GetCommand(id string) (command.Record, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cmd, ok := s.commands[id]
	return cmd, ok
}

type noopPublisher struct{}

func (noopPublisher) PublishTelemetry(context.Context, telemetry.Record) error { return nil }
func (noopPublisher) PublishCommand(context.Context, command.Record) error     { return nil }

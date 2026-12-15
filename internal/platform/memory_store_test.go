package platform

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"time"

	"iot/internal/telemetry"

	"iot/internal/command"
	"iot/internal/contracts"
)

type memoryStore struct {
	mu sync.RWMutex

	tenants    map[string]Tenant
	devices    map[string]Device
	commands   map[string]Command
	commandSeq int64
}

func newMemoryStore() *memoryStore {
	return &memoryStore{
		tenants:  map[string]Tenant{},
		devices:  map[string]Device{},
		commands: map[string]Command{},
	}
}

func deviceKey(tenantID, deviceID string) string {
	return tenantID + ":" + deviceID
}

func (s *memoryStore) CreateTenant(t Tenant) (Tenant, error) {
	if err := contracts.ValidateTenantName(t.Name); err != nil {
		return Tenant{}, err
	}
	if !contracts.IsValidTenantID(t.ID) {
		return Tenant{}, contracts.ErrInvalidTopicPart
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.tenants[t.ID]; exists {
		return Tenant{}, fmt.Errorf("tenant %w", ErrAlreadyExists)
	}
	s.tenants[t.ID] = t
	return t, nil
}

func (s *memoryStore) CreateDevice(d Device) (Device, error) {
	if err := contracts.ValidateProductID(d.ProductID); err != nil {
		return Device{}, err
	}
	if err := contracts.ValidateDeviceSecret(d.Secret); err != nil {
		return Device{}, err
	}
	if !contracts.IsValidTenantID(d.TenantID) || !contracts.IsValidTopicPart(d.DeviceID) {
		return Device{}, contracts.ErrInvalidTopicPart
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.tenants[d.TenantID]; !exists {
		return Device{}, fmt.Errorf("tenant %w", ErrNotFound)
	}
	key := deviceKey(d.TenantID, d.DeviceID)
	if _, exists := s.devices[key]; exists {
		return Device{}, fmt.Errorf("device %w", ErrAlreadyExists)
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
		return telemetry.Record{}, fmt.Errorf("device %w", ErrNotFound)
	}
	return rec, nil
}

func (s *memoryStore) CreateCommand(tenantID, deviceID string, payload json.RawMessage) (Command, error) {
	if err := validateCommandInput(tenantID, deviceID, payload); err != nil {
		return Command{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	key := deviceKey(tenantID, deviceID)
	if _, exists := s.devices[key]; !exists {
		return Command{}, fmt.Errorf("device %w", ErrNotFound)
	}
	s.commandSeq++
	id := fmt.Sprintf("cmd-%d", s.commandSeq)
	now := time.Now().UTC()
	cmd := Command{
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

func (s *memoryStore) AckCommandResultContext(ctx context.Context, id, tenantID, deviceID string, input contracts.CommandResult) (Command, error) {
	if err := ctx.Err(); err != nil {
		return Command{}, err
	}
	if err := contracts.ValidateDeviceIdentity(tenantID, deviceID); err != nil {
		return Command{}, err
	}
	if err := contracts.ValidateCommandID(id); err != nil {
		return Command{}, err
	}
	result, err := contracts.NormalizeCommandResult(input)
	if err != nil {
		return Command{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cmd, ok := s.commands[id]
	if !ok || cmd.TenantID != tenantID || cmd.DeviceID != deviceID {
		return Command{}, ErrNotFound
	}
	if cmd.Result != nil {
		a, _ := json.Marshal(cmd.Result)
		b, _ := json.Marshal(result)
		var av, bv any
		_ = json.Unmarshal(a, &av)
		_ = json.Unmarshal(b, &bv)
		if !reflect.DeepEqual(av, bv) {
			return Command{}, ErrAcknowledgementConflict
		}
		return cmd, nil
	}
	now := time.Now().UTC()
	decision, err := (command.Observation{Status: cmd.Status, Attempts: cmd.deliveryAttempt, ObservedAt: now,
		ExpiresAt: cmd.ExpiresAt, LeaseUntil: cmd.deliveryUntil, DeadlineAt: cmd.DeadlineAt}).FirstResult(result.Status)
	if err != nil {
		return Command{}, err
	}
	cmd.Status = decision.Status
	cmd.UpdatedAt = now
	cmd.Result = &result
	s.commands[id] = cmd
	return cmd, nil
}

func (s *memoryStore) AdmitCommandDelivery(ctx context.Context, event Command, lease time.Duration) (Command, error) {
	if err := ctx.Err(); err != nil {
		return Command{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cmd, ok := s.commands[event.ID]
	knownNotice := event.DispatchAttempts > 0 && event.DispatchAttempts <= cmd.DispatchAttempts
	if !ok || cmd.TenantID != event.TenantID || cmd.DeviceID != event.DeviceID || !knownNotice || cmd.deliveryAttempt != 0 ||
		!command.Deliver.Rule().Allows(cmd.Status) {
		return Command{}, ErrNotFound
	}
	cmd.deliveryAttempt = 1
	cmd.deliveryUntil = time.Now().Add(lease)
	s.commands[cmd.ID] = cmd
	return cmd, nil
}

func (s *memoryStore) MarkCommandSentContext(_ context.Context, attempt Command, ackTimeout time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cmd := s.commands[attempt.ID]
	rule := command.Deliver.Rule()
	if cmd.deliveryAttempt > 0 && cmd.deliveryAttempt == attempt.deliveryAttempt && rule.Allows(cmd.Status) {
		cmd.Status, cmd.DeadlineAt = rule.To, time.Now().Add(ackTimeout)
		s.commands[cmd.ID] = cmd
	}
	return nil
}

func (s *memoryStore) GetCommand(id string) (Command, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cmd, ok := s.commands[id]
	return cmd, ok
}

type noopPublisher struct{}

func (noopPublisher) PublishTelemetry(context.Context, telemetry.Record) error { return nil }
func (noopPublisher) PublishCommand(context.Context, Command) error            { return nil }

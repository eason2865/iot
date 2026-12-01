package platform

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"time"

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

func (s *memoryStore) RestoreTelemetryContext(ctx context.Context, rec TelemetryRecord) (TelemetryRecord, error) {
	if err := ctx.Err(); err != nil {
		return TelemetryRecord{}, err
	}
	if err := contracts.ValidateTelemetryPayload(rec.Payload); err != nil {
		return TelemetryRecord{}, err
	}
	if rec.ReceivedAt.IsZero() {
		return TelemetryRecord{}, fmt.Errorf("%w: original receive time is required", contracts.ErrInvalidEnvelope)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := deviceKey(rec.TenantID, rec.DeviceID)
	if _, exists := s.devices[key]; !exists {
		return TelemetryRecord{}, fmt.Errorf("device %w", ErrNotFound)
	}
	return rec, nil
}

func (s *memoryStore) CreateCommand(tenantID, deviceID string, payload json.RawMessage) (Command, error) {
	if err := ValidateCommandInput(tenantID, deviceID, payload); err != nil {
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
		UpdatedAt: now,
	}
	next, err := contracts.AdvanceCommandStatus(cmd.Status, contracts.CommandEventPublished)
	if err != nil {
		return Command{}, err
	}
	cmd.Status = next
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
	if cmd.Status == contracts.CommandStatusAcked || cmd.Status == contracts.CommandStatusTimeout || cmd.Status == contracts.CommandStatusFailed {
		if cmd.Result != nil {
			a, _ := json.Marshal(cmd.Result)
			b, _ := json.Marshal(result)
			var av, bv any
			_ = json.Unmarshal(a, &av)
			_ = json.Unmarshal(b, &bv)
			if !reflect.DeepEqual(av, bv) {
				return Command{}, ErrAcknowledgementConflict
			}
		}
		return cmd, nil
	}
	next, err := contracts.AdvanceCommandStatus(cmd.Status, contracts.CommandEvent(result.Status))
	if err != nil {
		return Command{}, err
	}
	cmd.Status = next
	cmd.UpdatedAt = time.Now().UTC()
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
	if !ok || cmd.TenantID != event.TenantID || cmd.DeviceID != event.DeviceID || cmd.DispatchAttempts != event.DispatchAttempts || cmd.deliveryAttempt != 0 ||
		(cmd.Status != CommandStatusCreated && cmd.Status != CommandStatusPublished) {
		return Command{}, ErrNotFound
	}
	cmd.deliveryAttempt = 1
	cmd.deliveryUntil = time.Now().Add(lease)
	s.commands[cmd.ID] = cmd
	return cmd, nil
}

func (s *memoryStore) MarkCommandSentContext(_ context.Context, attempt Command, deadline time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cmd := s.commands[attempt.ID]
	if cmd.deliveryAttempt == attempt.deliveryAttempt && (cmd.Status == CommandStatusCreated || cmd.Status == CommandStatusPublished) {
		cmd.Status, cmd.DeadlineAt = CommandStatusSent, deadline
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

func (noopPublisher) PublishTelemetry(context.Context, TelemetryRecord) error { return nil }
func (noopPublisher) PublishCommand(context.Context, Command) error           { return nil }

package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/managementwire"
	"iot/internal/readmodel"
	"iot/internal/telemetry"
	corev1 "iot/proto/core/v1"
)

func TestServiceRejectsInvalidMQTTTopicIdentifiers(t *testing.T) {
	svc := NewService(Ports{Devices: fakeRepo{}}, nil)

	if _, err := svc.CreateTenant(t.Context(), &corev1.CreateTenantRequest{Id: "tenant/#", Name: "bad"}); err == nil || !strings.Contains(err.Error(), "invalid MQTT topic") {
		t.Fatalf("CreateTenant() error = %v, want invalid MQTT topic", err)
	}
	if _, err := svc.CreateDevice(t.Context(), &corev1.CreateDeviceRequest{
		TenantId:  "tenant-a",
		DeviceId:  "device/+",
		ProductId: "product-x",
		Secret:    "example-device-secret",
	}); err == nil || !strings.Contains(err.Error(), "invalid MQTT topic") {
		t.Fatalf("CreateDevice() error = %v, want invalid MQTT topic", err)
	}
	if _, err := svc.CreateCommand(t.Context(), &corev1.CreateCommandRequest{
		TenantId: "tenant-a",
		DeviceId: "device/42",
		Payload:  json.RawMessage(`{"switch":"on"}`),
	}); err == nil || !strings.Contains(err.Error(), "invalid MQTT topic") {
		t.Fatalf("CreateCommand() error = %v, want invalid MQTT topic", err)
	}
}

func TestServiceRejectsNoncanonicalIdentifiers(t *testing.T) {
	svc := NewService(Ports{Devices: fakeRepo{}}, nil)
	for _, id := range []string{" tenant-a", "tenant-a ", "tenant\x00a", strings.Repeat("x", 65)} {
		if _, err := svc.CreateTenant(t.Context(), &corev1.CreateTenantRequest{Id: id, Name: "test"}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("tenant %q: %v", id, err)
		}
		if _, err := svc.CreateDevice(t.Context(), &corev1.CreateDeviceRequest{TenantId: "t", DeviceId: id, ProductId: "p", Secret: "example-device-secret"}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("device %q: %v", id, err)
		}
		if _, err := svc.CreateCommand(t.Context(), &corev1.CreateCommandRequest{TenantId: "t", DeviceId: id}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("command device %q: %v", id, err)
		}
	}
}

func TestServiceRejectsColonInTenantID(t *testing.T) {
	svc := NewService(Ports{Devices: fakeRepo{}}, nil)
	if _, err := svc.CreateTenant(t.Context(), &corev1.CreateTenantRequest{Id: "factory:line1", Name: "factory"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ambiguous MQTT tenant accepted: %v", err)
	}
	if _, err := svc.CreateDevice(t.Context(), &corev1.CreateDeviceRequest{TenantId: "factory:line1", DeviceId: "d", ProductId: "p", Secret: "example-device-secret"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ambiguous device tenant accepted: %v", err)
	}
}

func TestListCommandsScopesToTenant(t *testing.T) {
	svc := NewService(Ports{Commands: pagedFakeRepo{}}, nil)
	resp, err := svc.ListCommands(t.Context(), &corev1.ListCommandsRequest{
		TenantId: "tenant-a",
		PageSize: 10,
	})
	if err != nil {
		t.Fatalf("ListCommands() error = %v", err)
	}
	if len(resp.GetCommands()) != 1 || resp.GetCommands()[0].GetTenantId() != "tenant-a" {
		t.Fatalf("ListCommands() returned %+v, want tenant-a only", resp.GetCommands())
	}
}

func TestListCommandsRequiresTenant(t *testing.T) {
	svc := NewService(Ports{Commands: pagedFakeRepo{}}, nil)
	if _, err := svc.ListCommands(t.Context(), &corev1.ListCommandsRequest{}); err == nil || !strings.Contains(err.Error(), "tenantId is required") {
		t.Fatalf("ListCommands() error = %v, want tenantId required", err)
	}
}

// TestGetCommandScopesToTenant pins the tenant contract of the command detail
// endpoint. Before this, ListCommands and AckCommand required a tenant while
// GetCommand accepted a bare ID, so a caller could read any tenant's command and
// the three endpoints disagreed about their contract.
func TestGetCommandScopesToTenant(t *testing.T) {
	svc := NewService(Ports{Commands: commandRepo{}}, nil)

	if _, err := svc.GetCommand(t.Context(), &corev1.GetCommandRequest{Id: "cmd-a"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetCommand() without tenantId: code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}

	resp, err := svc.GetCommand(t.Context(), &corev1.GetCommandRequest{Id: "cmd-a", TenantId: "tenant-a"})
	if err != nil {
		t.Fatalf("GetCommand() for the owning tenant: %v", err)
	}
	if resp.GetCommand().GetId() != "cmd-a" {
		t.Fatalf("GetCommand() returned %+v", resp.GetCommand())
	}

	// A foreign tenant and a nonexistent command must be indistinguishable, so
	// the response cannot confirm that another tenant's command exists.
	foreign, err := svc.GetCommand(t.Context(), &corev1.GetCommandRequest{Id: "cmd-a", TenantId: "tenant-b"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("GetCommand() cross-tenant: code = %v, want NotFound (err=%v)", status.Code(err), err)
	}
	if foreign != nil {
		t.Fatal("GetCommand() returned a command for a foreign tenant")
	}
	if _, err := svc.GetCommand(t.Context(), &corev1.GetCommandRequest{Id: "missing", TenantId: "tenant-a"}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetCommand() unknown id: code = %v, want NotFound", status.Code(err))
	}
}

// TestValidationErrorsUseInvalidArgument guards the API status codes. iot-core
// used to return plain errors, and the gateway matched on message substrings, so
// "tenantId contains invalid MQTT topic characters" matched no pattern and
// surfaced as 502 Bad Gateway instead of 400.
func TestValidationErrorsUseInvalidArgument(t *testing.T) {
	svc := NewService(Ports{Devices: fakeRepo{}}, nil)

	if _, err := svc.CreateTenant(t.Context(), &corev1.CreateTenantRequest{Id: "tenant/#", Name: "bad"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateTenant() invalid id: code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
	if _, err := svc.ListCommands(t.Context(), &corev1.ListCommandsRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ListCommands() without tenant: code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := svc.GetDevice(t.Context(), &corev1.GetDeviceRequest{TenantId: "t", DeviceId: "d"}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetDevice() missing: code = %v, want NotFound", status.Code(err))
	}
}

// TestRepoErrorsMapToStatusCodes pins the repository-to-status translation that
// replaced substring matching in the gateway.
func TestRepoErrorsMapToStatusCodes(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want codes.Code
	}{
		{"not found", fmt.Errorf("tenant %w", contracts.ErrNotFound), codes.NotFound},
		{"already exists", fmt.Errorf("tenant %w", contracts.ErrAlreadyExists), codes.AlreadyExists},
		{"invalid page", fmt.Errorf("cursor: %w", readmodel.ErrInvalidPage), codes.InvalidArgument},
		{"unexpected", errors.New("connection reset"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := status.Code(mapRepoError(tc.err)); got != tc.want {
				t.Fatalf("mapRepoError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
	if err := mapRepoError(nil); err != nil {
		t.Fatalf("mapRepoError(nil) = %v, want nil", err)
	}

	svc := NewService(Ports{RegisterTenant: conflictRepo{}}, nil)
	if _, err := svc.CreateTenant(t.Context(), &corev1.CreateTenantRequest{Id: "tenant-a", Name: "A"}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("CreateTenant() duplicate: code = %v, want AlreadyExists (err=%v)", status.Code(err), err)
	}
}

type fakeRepo struct{ DeviceReader }

func (fakeRepo) GetDeviceContext(context.Context, string, string) (device.Device, error) {
	return device.Device{}, contracts.ErrNotFound
}

type pagedFakeRepo struct{ CommandReader }

func (pagedFakeRepo) ListCommandsPageContext(_ context.Context, page readmodel.PageRequest) ([]command.Record, string, error) {
	if page.TenantID != "tenant-a" {
		return nil, "", fmt.Errorf("unexpected tenant filter %q", page.TenantID)
	}
	return []command.Record{{ID: "cmd-a", TenantID: "tenant-a", DeviceID: "device-a", CreatedAt: time.Unix(1, 0).UTC()}}, "next", nil
}

// dupRepo always reports the telemetry as a duplicate, simulating a retry after
// a previous attempt wrote PostgreSQL but failed to publish to Kafka.
type dupRepo struct{ archived bool }

func (r dupRepo) RecordTelemetryContext(_ context.Context, env contracts.Envelope) (telemetry.Record, error) {
	if r.archived {
		return telemetry.Record{}, fmt.Errorf("receipt: %w", telemetry.ErrArchived)
	}
	return telemetry.FromEnvelope(env), telemetry.ErrDuplicate
}

// countingPublisher records how many times telemetry was published.
type countingPublisher struct{ telemetry int }

func (p *countingPublisher) PublishTelemetry(context.Context, telemetry.Record) error {
	p.telemetry++
	return nil
}

// TestIngestTelemetryRepublishesOnDuplicate pins the fix for the Kafka-loss
// race: when the first IngestTelemetry wrote PostgreSQL but failed to publish,
// a retry hits the duplicate branch. The duplicate branch must STILL publish to
// Kafka so the event reaches the worker/TDengine; otherwise the row exists but
// is never delivered downstream.
func TestIngestTelemetryRepublishesOnDuplicate(t *testing.T) {
	pub := &countingPublisher{}
	svc := NewService(Ports{Inbox: dupRepo{}}, pub)
	req := &corev1.IngestTelemetryRequest{
		MsgId: "m1", TenantId: "t1", DeviceId: "d1", Type: "telemetry", Version: "v1",
		Ts:      time.Now().UnixMilli(),
		Payload: []byte(`{}`),
	}
	resp, err := svc.IngestTelemetry(t.Context(), req)
	if err != nil || resp.GetRecord() == nil || pub.telemetry != 1 {
		t.Fatalf("online duplicate: response=%v publishes=%d err=%v", resp, pub.telemetry, err)
	}
	svc = NewService(Ports{Inbox: dupRepo{archived: true}}, pub)
	resp, err = svc.IngestTelemetry(t.Context(), req)
	if err != nil || resp == nil || resp.GetRecord() != nil || pub.telemetry != 1 {
		t.Fatalf("archived duplicate: response=%v publishes=%d err=%v", resp, pub.telemetry, err)
	}
}

// commandRepo serves a single command owned by tenant-a.
type commandRepo struct{ CommandReader }

func (commandRepo) GetCommandContext(_ context.Context, id string) (command.Record, error) {
	if id != "cmd-a" {
		return command.Record{}, contracts.ErrNotFound
	}
	return command.Record{ID: "cmd-a", TenantID: "tenant-a", DeviceID: "device-a"}, nil
}

// conflictRepo always reports a uniqueness conflict.
type conflictRepo struct{}

func (conflictRepo) CreateTenantContext(context.Context, device.Tenant) (device.Tenant, error) {
	return device.Tenant{}, fmt.Errorf("tenant %w", contracts.ErrAlreadyExists)
}

type contextualErrorRepo struct {
	DeviceReader
	CommandReader
}

func (contextualErrorRepo) GetDeviceContext(ctx context.Context, _, _ string) (device.Device, error) {
	return device.Device{}, ctx.Err()
}

func (contextualErrorRepo) GetDeviceStatusContext(ctx context.Context, _, _ string) (device.DeviceStatus, error) {
	return device.DeviceStatus{}, ctx.Err()
}

func (contextualErrorRepo) GetCommandContext(ctx context.Context, _ string) (command.Record, error) {
	return command.Record{}, ctx.Err()
}

func TestLookupsPreserveRequestCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	svc := NewService(Ports{Commands: contextualErrorRepo{}, Devices: contextualErrorRepo{}}, nil)
	_, deviceErr := svc.GetDevice(ctx, &corev1.GetDeviceRequest{TenantId: "t", DeviceId: "d"})
	_, stateErr := svc.GetDeviceStatus(ctx, &corev1.GetDeviceStatusRequest{TenantId: "t", DeviceId: "d"})
	_, commandErr := svc.GetCommand(ctx, &corev1.GetCommandRequest{TenantId: "t", Id: "c"})
	for _, err := range []error{deviceErr, stateErr, commandErr} {
		if status.Code(err) != codes.Canceled {
			t.Errorf("error=%v, want canceled", err)
		}
	}
}

func TestManagedTelemetryPreservesBackfill(t *testing.T) {
	for _, backfill := range []bool{false, true} {
		record := telemetry.Record{Backfill: backfill, ReceivedAt: time.Now().UTC()}
		got := managementwire.Telemetry(telemetryToPB(record))
		if got.Backfill != backfill || !got.ReceivedAt.Equal(record.ReceivedAt) {
			t.Fatal(got)
		}
	}
}

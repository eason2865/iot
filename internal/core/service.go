package core

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/readmodel"
	"iot/internal/telemetry"
	corev1 "iot/proto/core/v1"
)

type Repository interface {
	telemetry.Inbox
	command.ResultStore
	CreateTenantContext(context.Context, device.Tenant) (device.Tenant, error)
	CreateDeviceContext(context.Context, device.Device) (device.Device, error)
	GetDeviceContext(context.Context, string, string) (device.Device, error)
	GetDeviceStatusContext(context.Context, string, string) (device.DeviceStatus, error)
	CreateCommandWithTTL(context.Context, string, string, string, json.RawMessage, *int32) (command.Record, error)
	GetCommandContext(context.Context, string) (command.Record, error)
	GetCommandByKeyContext(context.Context, string, string, string) (command.Record, error)
	TenantOverview(context.Context, string, time.Time) (readmodel.TenantOverview, error)
	ListTenantsPageContext(context.Context, readmodel.PageRequest) ([]device.Tenant, string, error)
	ListDevicesPageContext(context.Context, readmodel.PageRequest) ([]device.Device, string, error)
	ListCommandsPageContext(context.Context, readmodel.PageRequest) ([]command.Record, string, error)
	ListTelemetryPageContext(context.Context, readmodel.PageRequest) ([]telemetry.Record, string, error)
}

type telemetryPublisher interface {
	PublishTelemetry(context.Context, telemetry.Record) error
}

type Service struct {
	corev1.UnimplementedCoreServiceServer
	repo      Repository
	publisher telemetryPublisher
}

func NewService(repo Repository, publisher telemetryPublisher) *Service {
	return &Service{repo: repo, publisher: publisher}
}

func (s *Service) GetTenantOverview(ctx context.Context, req *corev1.TenantOverviewRequest) (*corev1.TenantOverview, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) {
		return nil, status.Error(codes.InvalidArgument, "invalid tenant")
	}
	start := time.Now().UTC().Truncate(time.Second).Add(-24 * time.Hour)
	o, err := s.repo.TenantOverview(ctx, req.GetTenantId(), start)
	if err != nil {
		return nil, mapRepoError(err)
	}
	return &corev1.TenantOverview{DeviceCount: o.DeviceCount, CommandCount: o.CommandCount, UnsuccessfulCommands: o.UnsuccessfulCommands, HourlyTelemetry: o.HourlyTelemetry, WindowStart: timestamppb.New(start)}, nil
}

func (s *Service) CreateTenant(ctx context.Context, req *corev1.CreateTenantRequest) (*corev1.Tenant, error) {
	if req.GetId() == "" || req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "id and name are required")
	}
	if !contracts.IsValidTenantID(req.GetId()) {
		return nil, status.Error(codes.InvalidArgument, "tenantId contains invalid MQTT topic characters")
	}
	if err := contracts.ValidateTenantName(req.GetName()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	tenant, err := s.repo.CreateTenantContext(ctx, device.Tenant{ID: req.GetId(), Name: req.GetName()})
	if err != nil {
		return nil, mapRepoError(err)
	}
	return &corev1.Tenant{Id: tenant.ID, Name: tenant.Name}, nil
}

func (s *Service) ListTenants(ctx context.Context, req *corev1.ListTenantsRequest) (*corev1.ListTenantsResponse, error) {
	page, err := readmodel.NormalizePageRequest(int(req.GetPageSize()), req.GetCursor())
	if err != nil {
		return nil, mapRepoError(err)
	}
	tenants, nextCursor, err := s.repo.ListTenantsPageContext(ctx, page)
	if err != nil {
		return nil, mapRepoError(err)
	}
	out := make([]*corev1.Tenant, 0, len(tenants))
	for _, tenant := range tenants {
		out = append(out, &corev1.Tenant{Id: tenant.ID, Name: tenant.Name})
	}
	return &corev1.ListTenantsResponse{Tenants: out, NextCursor: nextCursor}, nil
}

func (s *Service) CreateDevice(ctx context.Context, req *corev1.CreateDeviceRequest) (*corev1.Device, error) {
	if req.GetTenantId() == "" || req.GetDeviceId() == "" || req.GetProductId() == "" || req.GetSecret() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenantId, deviceId, productId and secret are required")
	}
	if !contracts.IsValidTenantID(req.GetTenantId()) || !contracts.IsValidTopicPart(req.GetDeviceId()) {
		return nil, status.Error(codes.InvalidArgument, "tenantId or deviceId contains invalid MQTT topic characters")
	}
	if err := contracts.ValidateDeviceSecret(req.GetSecret()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := contracts.ValidateProductID(req.GetProductId()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	device, err := s.repo.CreateDeviceContext(ctx, device.Device{
		TenantID:  req.GetTenantId(),
		DeviceID:  req.GetDeviceId(),
		ProductID: req.GetProductId(),
		Secret:    req.GetSecret(),
	})
	if err != nil {
		return nil, mapRepoError(err)
	}
	return deviceToPB(device), nil
}

func (s *Service) ListDevices(ctx context.Context, req *corev1.ListDevicesRequest) (*corev1.ListDevicesResponse, error) {
	page, err := readmodel.NormalizeListRequest(readmodel.PageRequest{TenantID: req.GetTenantId(), Size: int(req.GetPageSize()), Cursor: req.GetCursor()}, "devices")
	if err != nil {
		return nil, mapRepoError(err)
	}
	devices, nextCursor, err := s.repo.ListDevicesPageContext(ctx, page)
	if err != nil {
		return nil, mapRepoError(err)
	}
	out := make([]*corev1.Device, 0, len(devices))
	for _, device := range devices {
		out = append(out, deviceToPB(device))
	}
	return &corev1.ListDevicesResponse{Devices: out, NextCursor: nextCursor}, nil
}

func (s *Service) GetDevice(ctx context.Context, req *corev1.GetDeviceRequest) (*corev1.GetDeviceResponse, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, mapRepoError(err)
	}
	device, err := s.repo.GetDeviceContext(ctx, req.GetTenantId(), req.GetDeviceId())
	if err != nil {
		return nil, mapRepoError(err)
	}
	return &corev1.GetDeviceResponse{Device: deviceToPB(device)}, nil
}

func (s *Service) GetDeviceStatus(ctx context.Context, req *corev1.GetDeviceStatusRequest) (*corev1.GetDeviceStatusResponse, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, mapRepoError(err)
	}
	deviceStatus, err := s.repo.GetDeviceStatusContext(ctx, req.GetTenantId(), req.GetDeviceId())
	if err != nil {
		return nil, mapRepoError(err)
	}
	return &corev1.GetDeviceStatusResponse{Status: deviceStatusToPB(deviceStatus)}, nil
}

func (s *Service) ListTelemetry(ctx context.Context, req *corev1.ListTelemetryRequest) (*corev1.ListTelemetryResponse, error) {
	page, err := listPageFromRPC(int(req.GetPageSize()), req.GetCursor(), req.GetTenantId(), req.GetDeviceId(), req.GetStartTime(), req.GetEndTime(), req.GetSort(), req.GetType(), "", "telemetry")
	if err != nil {
		return nil, mapRepoError(err)
	}
	records, nextCursor, err := s.repo.ListTelemetryPageContext(ctx, page)
	if err != nil {
		return nil, mapRepoError(err)
	}
	out := make([]*corev1.TelemetryRecord, 0, len(records))
	for _, record := range records {
		out = append(out, telemetryToPB(record))
	}
	return &corev1.ListTelemetryResponse{Records: out, NextCursor: nextCursor}, nil
}

func (s *Service) IngestTelemetry(ctx context.Context, req *corev1.IngestTelemetryRequest) (*corev1.IngestTelemetryResponse, error) {
	envelope := envelopeFromPB(req)
	// The REST ingest path must enforce the same envelope contract as the MQTT
	// path; otherwise malformed records reach Kafka and poison the worker/DLQ.
	if err := contracts.ValidateEnvelopeFields(envelope); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid telemetry envelope: %v", err)
	}
	record, err := s.repo.RecordTelemetryContext(ctx, envelope)
	if err != nil && !telemetry.IsDuplicate(err) {
		return nil, mapRepoError(err)
	}
	// Always publish to Kafka so the telemetry reaches device-worker and
	// TDengine through the same unified event path as MQTT-originated data.
	// This must also run on the duplicate path: a previous attempt may have
	// written PostgreSQL but failed to publish to Kafka (e.g. broker outage),
	// in which case the row exists but the event never reached the worker.
	// Republishing is safe — the worker's duplicate handling makes the
	// PostgreSQL re-write idempotent and compensates the TDengine sink via
	// tdengine_written.
	if s.publisher != nil {
		if err := s.publisher.PublishTelemetry(ctx, record); err != nil {
			// The row is stored, so the caller may retry: a resend is idempotent
			// and covers the "PostgreSQL committed but Kafka did not" window.
			return nil, status.Errorf(codes.Unavailable, "telemetry stored but not published: %v", err)
		}
	}
	return &corev1.IngestTelemetryResponse{Record: telemetryToPB(record)}, nil
}

func (s *Service) CreateCommand(ctx context.Context, req *corev1.CreateCommandRequest) (*corev1.CreateCommandResponse, error) {
	if req.GetTenantId() == "" || req.GetDeviceId() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenantId and deviceId are required")
	}
	if !contracts.IsValidTenantID(req.GetTenantId()) || !contracts.IsValidTopicPart(req.GetDeviceId()) {
		return nil, status.Error(codes.InvalidArgument, "tenantId or deviceId contains invalid MQTT topic characters")
	}
	if err := contracts.ValidateIdempotencyKey(req.GetIdempotencyKey()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	// CommandDispatcher claims and publishes the stored command asynchronously.
	command, err := s.repo.CreateCommandWithTTL(ctx, req.GetTenantId(), req.GetDeviceId(), req.GetIdempotencyKey(), req.GetPayload(), req.TtlSeconds)
	if errors.Is(err, contracts.ErrStoreUnavailable) {
		return nil, status.Error(codes.Unavailable, "command storage temporarily unavailable")
	}
	if err != nil {
		return nil, mapRepoError(err)
	}
	return &corev1.CreateCommandResponse{Command: commandToPB(command)}, nil
}

func (s *Service) ListCommands(ctx context.Context, req *corev1.ListCommandsRequest) (*corev1.ListCommandsResponse, error) {
	page, err := listPageFromRPC(int(req.GetPageSize()), req.GetCursor(), req.GetTenantId(), req.GetDeviceId(), req.GetStartTime(), req.GetEndTime(), req.GetSort(), "", req.GetStatus(), "commands")
	if err != nil {
		return nil, mapRepoError(err)
	}
	if req.GetTenantId() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenantId is required")
	}
	if !contracts.IsValidTenantID(req.GetTenantId()) {
		return nil, status.Error(codes.InvalidArgument, "tenantId contains invalid MQTT topic characters")
	}
	commands, nextCursor, err := s.repo.ListCommandsPageContext(ctx, page)
	if err != nil {
		return nil, mapRepoError(err)
	}
	out := make([]*corev1.Command, 0, len(commands))
	for _, command := range commands {
		out = append(out, commandToPB(command))
	}
	return &corev1.ListCommandsResponse{Commands: out, NextCursor: nextCursor}, nil
}

func (s *Service) GetCommand(ctx context.Context, req *corev1.GetCommandRequest) (*corev1.GetCommandResponse, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) {
		return nil, status.Error(codes.InvalidArgument, "valid tenantId is required")
	}
	var command command.Record
	var err error
	if req.DeviceId != "" || req.IdempotencyKey != "" {
		if req.Id != "" || req.IdempotencyKey == "" || contracts.ValidateDeviceIdentity(req.TenantId, req.DeviceId) != nil || contracts.ValidateIdempotencyKey(req.IdempotencyKey) != nil {
			return nil, status.Error(codes.InvalidArgument, "supply command ID or device ID and request key")
		}
		command, err = s.repo.GetCommandByKeyContext(ctx, req.TenantId, req.DeviceId, req.IdempotencyKey)
	} else {
		if err := contracts.ValidateCommandID(req.GetId()); err != nil {
			return nil, mapRepoError(err)
		}
		command, err = s.repo.GetCommandContext(ctx, req.GetId())
	}
	if err != nil {
		return nil, mapRepoError(err)
	}
	// A command that exists in another tenant is reported as not found, so the
	// response cannot confirm that another tenant's data exists.
	if command.TenantID != req.GetTenantId() || (req.DeviceId != "" && command.DeviceID != req.DeviceId) {
		return nil, status.Error(codes.NotFound, "command not found")
	}
	return &corev1.GetCommandResponse{Command: commandToPB(command)}, nil
}

func (s *Service) AckCommand(ctx context.Context, req *corev1.AckCommandRequest) (*corev1.AckCommandResponse, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, mapRepoError(err)
	}
	if err := contracts.ValidateCommandID(req.GetId()); err != nil {
		return nil, mapRepoError(err)
	}
	if req.GetResult() == nil {
		return nil, status.Error(codes.InvalidArgument, "execution result is required")
	}
	result, err := contracts.NormalizeCommandResult(contracts.CommandResult{Status: contracts.CommandStatus(req.Result.Status), ErrorCode: req.Result.ErrorCode, Payload: req.Result.Payload})
	if err != nil {
		return nil, mapRepoError(err)
	}
	command, err := s.repo.AckCommandResultContext(ctx, req.GetId(), req.GetTenantId(), req.GetDeviceId(), result)
	if err != nil {
		return nil, mapRepoError(err)
	}
	return &corev1.AckCommandResponse{Command: commandToPB(command)}, nil
}

func listPageFromRPC(size int, cursor, tenant, device string, start, end *timestamppb.Timestamp, sort, kindFilter, state, kind string) (readmodel.PageRequest, error) {
	page := readmodel.PageRequest{Size: size, Cursor: cursor, TenantID: tenant, DeviceID: device, Sort: sort, Type: kindFilter, Status: state}
	if start != nil {
		if err := start.CheckValid(); err != nil {
			return page, readmodel.ErrInvalidPage
		}
		page.StartTime = start.AsTime()
		page.HasStartTime = true
	}
	if end != nil {
		if err := end.CheckValid(); err != nil {
			return page, readmodel.ErrInvalidPage
		}
		page.EndTime = end.AsTime()
		page.HasEndTime = true
	}
	return readmodel.NormalizeListRequest(page, kind)
}

func envelopeFromPB(req *corev1.IngestTelemetryRequest) contracts.Envelope {
	return contracts.Envelope{
		MsgID:    req.GetMsgId(),
		TenantID: req.GetTenantId(),
		DeviceID: req.GetDeviceId(),
		Ts:       req.GetTs(),
		Type:     req.GetType(),
		Version:  req.GetVersion(),
		Payload:  json.RawMessage(req.GetPayload()),
	}
}

func deviceToPB(device device.Device) *corev1.Device {
	return &corev1.Device{
		TenantId:  device.TenantID,
		DeviceId:  device.DeviceID,
		ProductId: device.ProductID,
		CreatedAt: toTimestamp(device.CreatedAt),
	}
}

func deviceStatusToPB(status device.DeviceStatus) *corev1.DeviceStatus {
	return &corev1.DeviceStatus{
		TenantId:   status.TenantID,
		DeviceId:   status.DeviceID,
		Online:     status.Online,
		LastSeenAt: toTimestamp(status.LastSeenAt),
	}
}

func telemetryToPB(record telemetry.Record) *corev1.TelemetryRecord {
	return &corev1.TelemetryRecord{
		MsgId:      record.MsgID,
		TenantId:   record.TenantID,
		DeviceId:   record.DeviceID,
		Ts:         record.Ts,
		Type:       record.Type,
		Version:    record.Version,
		Payload:    []byte(record.Payload),
		ReceivedAt: toTimestamp(record.ReceivedAt),
		Backfill:   record.Backfill,
	}
}

func commandToPB(command command.Record) *corev1.Command {
	return &corev1.Command{
		Id:            command.ID,
		TenantId:      command.TenantID,
		DeviceId:      command.DeviceID,
		Status:        string(command.Status),
		Payload:       []byte(command.Payload),
		CreatedAt:     toTimestamp(command.CreatedAt),
		UpdatedAt:     toTimestamp(command.UpdatedAt),
		ExpiresAt:     toTimestamp(command.ExpiresAt),
		TimeoutReason: command.TimeoutReason(),
		Result:        resultToPB(command.Result),
	}
}

func resultToPB(result *contracts.CommandResult) *corev1.CommandResult {
	if result == nil {
		return nil
	}
	return &corev1.CommandResult{Status: string(result.Status), ErrorCode: result.ErrorCode, Payload: result.Payload}
}

func toTimestamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t.UTC())
}

// mapRepoError converts a repository error into a gRPC status error. The REST
// gateway maps status codes to HTTP statuses, so neither layer has to match on
// message text; doing that by substring previously turned "invalid topic
// characters" into 502 and "does not belong to device" into 502 as well.
func mapRepoError(err error) error {
	if errors.Is(err, contracts.ErrInvalidPayload) || errors.Is(err, contracts.ErrInvalidDeviceSecret) {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	switch {
	case err == nil:
		return nil
	case errors.Is(err, contracts.ErrReadOnlyProtocol), errors.Is(err, readmodel.ErrListItemTooLarge):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, readmodel.ErrInvalidPage):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, contracts.ErrInvalidEnvelope):
		return status.Error(codes.InvalidArgument, err.Error())
	case contracts.IsNotFound(err):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "database operation timed out")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request canceled")
	case errors.Is(err, command.ErrAcknowledgementConflict):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, contracts.ErrConfigConflict):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, command.ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, err.Error())
	case contracts.IsAlreadyExists(err):
		return status.Error(codes.AlreadyExists, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

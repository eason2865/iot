package core

import (
	"context"
	"errors"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"iot/internal/alarm"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/energy"
	"iot/internal/fleetwire"
	"iot/internal/notification"
	"iot/internal/productmodel"
	"iot/internal/readmodel"
	"iot/internal/telemetry"
	corev1 "iot/proto/core/v1"
)

type FleetRepository interface {
	ListTelemetryArchives(context.Context, string, string) ([]readmodel.ArchiveEntry, error)
	ListProductModels(context.Context, string, string, string, int) ([]readmodel.ModelSummary, error)
	ProductModel(context.Context, string, string, int) (productmodel.Model, error)
	PublishProductModel(context.Context, string, productmodel.Model) error
	FleetDevice(context.Context, string, string) (device.Profile, error)
	FleetDevices(context.Context, string, string, string, string) ([]device.Profile, error)
	ImportFleetDevices(context.Context, string, []device.Registration) error
	UpdateFleetDevice(context.Context, string, string, device.Update) error
	FleetShadow(context.Context, string, string) (contracts.DeviceShadow, error)
	SetDesiredShadow(context.Context, string, string, int64, contracts.ShadowSettings) error
	FleetHistory(context.Context, string, string, string, time.Time, time.Time, bool) ([]telemetry.Point, productmodel.Metric, error)
	EnergySites(context.Context, string, string, string) ([]energy.Site, error)
	FleetRules(context.Context, string, alarm.RulePageFilter) ([]alarm.Rule, error)
	SaveFleetRule(context.Context, string, int64, alarm.Rule) error
	FleetAlarms(context.Context, string, int64, int64) ([]readmodel.FleetAlarm, error)
	FailedWebhookDeliveries(context.Context, string, int64) ([]notification.FailedWebhookDelivery, error)
	RetryWebhookDelivery(context.Context, string, int64) error
	ConfirmFleetAlarm(context.Context, string, int64, string, string) error
}

type FleetService struct {
	corev1.UnimplementedFleetServiceServer
	repo FleetRepository
}

func NewFleetService(repo FleetRepository) *FleetService {
	return &FleetService{repo: repo}
}

func fleetRPCError(err error) error {
	switch {
	case errors.Is(err, productmodel.ErrInvalidInput), errors.Is(err, contracts.ErrReadOnlyProtocol):
		return status.Error(codes.InvalidArgument, "invalid fleet input")
	case errors.Is(err, contracts.ErrConfigConflict):
		return status.Error(codes.Aborted, "fleet record changed")
	}
	if mapped := mapRepoError(err); status.Code(mapped) != codes.Internal {
		return mapped
	}
	return status.Error(codes.Internal, "fleet storage operation failed")
}

func (s *FleetService) GetFleetModel(ctx context.Context, req *corev1.FleetModelRequest) (*corev1.FleetModel, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || contracts.ValidateProductID(req.GetProductId()) != nil || req.GetVersion() < 1 {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	m, err := s.repo.ProductModel(ctx, req.GetTenantId(), req.GetProductId(), int(req.GetVersion()))
	if err != nil {
		return nil, fleetRPCError(err)
	}
	return fleetwire.Encode(m), nil
}

func (s *FleetService) ListFleetModels(ctx context.Context, req *corev1.ListFleetModelsRequest) (*corev1.ListFleetModelsResponse, error) {
	tenant, product := req.GetTenantId(), req.GetProductId()
	after, version := req.GetAfterProduct(), req.GetAfterVersion()
	if !contracts.IsValidTenantID(tenant) ||
		(product != "" && contracts.ValidateProductID(product) != nil) ||
		(after != "" && contracts.ValidateProductID(after) != nil) ||
		(after != "" && product != "" && after != product) ||
		version < 0 || (after == "") != (version == 0) {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	models, err := s.repo.ListProductModels(ctx, tenant, product, after, int(version))
	if err != nil {
		return nil, fleetRPCError(err)
	}
	out := &corev1.ListFleetModelsResponse{HasMore: len(models) > 50}
	for _, m := range models[:min(len(models), 50)] {
		out.Models = append(out.Models, &corev1.FleetModelSummary{Id: m.ID, Label: m.Label, Version: int32(m.Version), MetricLabels: m.MetricLabels, SupportsOta: m.SupportsOTA})
	}
	return out, nil
}

func (s *FleetService) PublishFleetModel(ctx context.Context, req *corev1.PublishFleetModelRequest) (*emptypb.Empty, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || req.GetModel() == nil {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	model := fleetwire.Decode(req.GetModel())
	return &emptypb.Empty{}, fleetRPCError(s.repo.PublishProductModel(ctx, req.GetTenantId(), model))
}

func (s *FleetService) ListFleetDevices(ctx context.Context, req *corev1.ListFleetDevicesRequest) (*corev1.ListFleetDevicesResponse, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || !readmodel.ValidFleetFilter(req.GetSiteId()) ||
		!readmodel.ValidFleetFilter(req.GetProductId()) || !readmodel.ValidFleetFilter(req.GetAfterDeviceId()) {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	items, err := s.repo.FleetDevices(ctx, req.GetTenantId(), req.GetSiteId(), req.GetProductId(), req.GetAfterDeviceId())
	if err != nil {
		return nil, fleetRPCError(err)
	}
	out := &corev1.ListFleetDevicesResponse{}
	if len(items) > 100 {
		items = items[:100]
		out.NextDeviceId = items[99].DeviceID
	}
	for _, d := range items {
		out.Devices = append(out.Devices, fleetDeviceToPB(d))
	}
	return out, nil
}

func fleetDeviceToPB(d device.Profile) *corev1.FleetDevice {
	var lastSeen *timestamppb.Timestamp
	if d.LastSeen != nil {
		lastSeen = timestamppb.New(*d.LastSeen)
	}
	return &corev1.FleetDevice{
		DeviceId: d.DeviceID, ProductId: d.ProductID, SiteId: d.SiteID, ModelVersion: int32(d.ModelVersion),
		Revision: d.Revision, Lifecycle: d.Lifecycle, Revoked: d.Revoked, LastSeenAt: lastSeen,
	}
}

func (s *FleetService) GetFleetDevice(ctx context.Context, req *corev1.FleetDeviceRequest) (*corev1.FleetDevice, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, fleetRPCError(err)
	}
	d, err := s.repo.FleetDevice(ctx, req.GetTenantId(), req.GetDeviceId())
	if err != nil {
		return nil, fleetRPCError(err)
	}
	return fleetDeviceToPB(d), nil
}

func (s *FleetService) ImportFleetDevices(ctx context.Context, req *corev1.ImportFleetDevicesRequest) (*emptypb.Empty, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || len(req.GetDevices()) == 0 || len(req.GetDevices()) > 20 {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	items := make([]device.Registration, 0, len(req.GetDevices()))
	for _, d := range req.GetDevices() {
		items = append(items, device.Registration{DeviceID: d.GetDeviceId(), ProductID: d.GetProductId(), SiteID: d.GetSiteId(), Secret: d.GetSecret()})
	}
	return &emptypb.Empty{}, fleetRPCError(s.repo.ImportFleetDevices(ctx, req.GetTenantId(), items))
}

func (s *FleetService) UpdateFleetDevice(ctx context.Context, req *corev1.UpdateFleetDeviceRequest) (*emptypb.Empty, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, fleetRPCError(err)
	}
	in := device.Update{Revision: req.GetRevision(), SiteID: req.SiteId, Lifecycle: req.GetLifecycle(), Secret: req.GetSecret(), Revoke: req.GetRevoke()}
	return &emptypb.Empty{}, fleetRPCError(s.repo.UpdateFleetDevice(ctx, req.GetTenantId(), req.GetDeviceId(), in))
}

func (s *FleetService) GetFleetShadow(ctx context.Context, req *corev1.FleetDeviceRequest) (*corev1.FleetShadow, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, fleetRPCError(err)
	}
	record, err := s.repo.FleetShadow(ctx, req.GetTenantId(), req.GetDeviceId())
	if err != nil {
		return nil, fleetRPCError(err)
	}
	return &corev1.FleetShadow{
		Version: record.Version, ReportedVersion: record.ReportedVersion, InSync: record.InSync,
		Desired:  &corev1.FleetShadowSettings{ReportIntervalSeconds: record.Desired.ReportIntervalSeconds},
		Reported: &corev1.FleetShadowSettings{ReportIntervalSeconds: record.Reported.ReportIntervalSeconds},
	}, nil
}

func (s *FleetService) SetDesiredFleetShadow(ctx context.Context, req *corev1.SetDesiredFleetShadowRequest) (*emptypb.Empty, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, fleetRPCError(err)
	}
	if req.Version == nil || req.Settings == nil {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	settings := contracts.ShadowSettings{ReportIntervalSeconds: req.Settings.ReportIntervalSeconds}
	return &emptypb.Empty{}, fleetRPCError(s.repo.SetDesiredShadow(ctx, req.GetTenantId(), req.GetDeviceId(), *req.Version, settings))
}

func (s *FleetService) GetFleetHistory(ctx context.Context, req *corev1.GetFleetHistoryRequest) (*corev1.GetFleetHistoryResponse, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, fleetRPCError(err)
	}
	if req.GetFrom().CheckValid() != nil || req.GetTo().CheckValid() != nil {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	items, metric, err := s.repo.FleetHistory(ctx, req.GetTenantId(), req.GetDeviceId(), req.GetMetric(), req.GetFrom().AsTime(), req.GetTo().AsTime(), req.GetReceived())
	if err != nil {
		return nil, fleetRPCError(err)
	}
	out := &corev1.GetFleetHistoryResponse{Metric: fleetwire.EncodeMetric(metric)}
	for _, p := range items {
		out.Points = append(out.Points, &corev1.FleetPoint{At: timestamppb.New(p.At), Value: p.Value, Samples: int64(p.Count)})
	}
	return out, nil
}

func (s *FleetService) ListEnergySites(ctx context.Context, req *corev1.ListEnergySitesRequest) (*corev1.ListEnergySitesResponse, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || !readmodel.ValidFleetFilter(req.GetAfterSite()) || !readmodel.ValidFleetFilter(req.GetAfterProduct()) || (req.GetAfterSite() == "") != (req.GetAfterProduct() == "") {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	items, err := s.repo.EnergySites(ctx, req.GetTenantId(), req.GetAfterSite(), req.GetAfterProduct())
	if err != nil {
		return nil, fleetRPCError(err)
	}
	out := &corev1.ListEnergySitesResponse{HasMore: len(items) > 100}
	for _, site := range items[:min(len(items), 100)] {
		metrics := make(map[string]*corev1.SiteMetric, len(site.Metrics))
		for key, metric := range site.Metrics {
			metrics[key] = &corev1.SiteMetric{Value: metric.Value, FreshDevices: int64(metric.FreshDevices), StaleDevices: int64(metric.StaleDevices)}
		}
		out.Sites = append(out.Sites, &corev1.EnergySite{
			SiteId: site.SiteID, ProductId: site.ProductID, Devices: int64(site.Devices), Metrics: metrics,
		})
	}
	return out, nil
}

func fleetRuleToPB(rule alarm.Rule) *corev1.FleetRule {
	return &corev1.FleetRule{Id: rule.ID, ProductId: rule.ProductID, ModelVersion: int32(rule.ModelVersion), Metric: rule.Metric, Threshold: rule.Threshold, Direction: rule.Direction, DurationSeconds: int64(rule.DurationSec)}
}

func (s *FleetService) ListFleetRules(ctx context.Context, req *corev1.ListFleetRulesRequest) (*corev1.ListFleetRulesResponse, error) {
	filter := alarm.RulePageFilter{AfterID: req.GetAfterId(), ProductID: req.GetProductId(), ModelVersion: int(req.GetModelVersion()), Metric: req.GetMetric()}
	if !contracts.IsValidTenantID(req.GetTenantId()) || filter.AfterID < 0 {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	if filter.ProductID != "" || filter.ModelVersion != 0 || filter.Metric != "" {
		if contracts.ValidateProductID(filter.ProductID) != nil || filter.ModelVersion < 1 || filter.Metric == "" {
			return nil, fleetRPCError(productmodel.ErrInvalidInput)
		}
	}
	items, err := s.repo.FleetRules(ctx, req.GetTenantId(), filter)
	if err != nil {
		return nil, fleetRPCError(err)
	}
	out := &corev1.ListFleetRulesResponse{}
	if len(items) > 50 {
		items = items[:50]
		out.NextId = items[len(items)-1].ID
	}
	for _, rule := range items {
		out.Rules = append(out.Rules, fleetRuleToPB(rule))
	}
	return out, nil
}

func (s *FleetService) CreateFleetRule(ctx context.Context, req *corev1.CreateFleetRuleRequest) (*emptypb.Empty, error) {
	rule := req.GetRule()
	duration := rule.GetDurationSeconds()
	if !contracts.IsValidTenantID(req.GetTenantId()) || duration < 1 || duration > 86400 {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	in := alarm.Rule{ProductID: rule.GetProductId(), ModelVersion: int(rule.GetModelVersion()), Metric: rule.GetMetric(), Threshold: rule.GetThreshold(), Direction: rule.GetDirection(), DurationSec: int(duration)}
	return &emptypb.Empty{}, fleetRPCError(s.repo.SaveFleetRule(ctx, req.GetTenantId(), req.GetReplacesId(), in))
}

func (s *FleetService) ListFleetAlarms(ctx context.Context, req *corev1.ListFleetAlarmsRequest) (*corev1.ListFleetAlarmsResponse, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || req.GetBeforeId() < 0 {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	items, err := s.repo.FleetAlarms(ctx, req.GetTenantId(), 0, req.GetBeforeId())
	if err != nil {
		return nil, fleetRPCError(err)
	}
	out := &corev1.ListFleetAlarmsResponse{}
	if len(items) > 50 {
		items = items[:50]
		out.NextId = items[49].ID
	}
	for _, a := range items {
		out.Alarms = append(out.Alarms, fleetAlarmToPB(a))
	}
	return out, nil
}

func (s *FleetService) GetFleetAlarm(ctx context.Context, req *corev1.FleetAlarmRequest) (*corev1.FleetAlarm, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || req.GetId() <= 0 {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	items, err := s.repo.FleetAlarms(ctx, req.GetTenantId(), req.GetId(), 0)
	if err != nil {
		return nil, fleetRPCError(err)
	}
	if len(items) == 0 {
		return nil, fleetRPCError(contracts.ErrNotFound)
	}
	return fleetAlarmToPB(items[0]), nil
}

func (s *FleetService) ConfirmFleetAlarm(ctx context.Context, req *corev1.ConfirmFleetAlarmRequest) (*emptypb.Empty, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || req.GetId() <= 0 || strings.TrimSpace(req.GetActor()) == "" {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	return &emptypb.Empty{}, fleetRPCError(s.repo.ConfirmFleetAlarm(ctx, req.GetTenantId(), req.GetId(), req.GetActor(), strings.TrimSpace(req.GetNote())))
}

func fleetAlarmToPB(a readmodel.FleetAlarm) *corev1.FleetAlarm {
	return &corev1.FleetAlarm{
		Id: a.ID, DeviceId: a.DeviceID, Rule: fleetRuleToPB(a.Rule), OpenedAt: timestamppb.New(a.Opened), Value: a.Value,
		ConfirmedAt: fleetTimestamp(a.Confirmed), ConfirmedBy: a.ConfirmedBy, Note: a.Note, RecoveredAt: fleetTimestamp(a.Recovered), RetiredAt: fleetTimestamp(a.Retired),
	}
}

func fleetTimestamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

func (s *FleetService) ListFailedWebhookDeliveries(ctx context.Context, req *corev1.ListFailedWebhookDeliveriesRequest) (*corev1.ListFailedWebhookDeliveriesResponse, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || req.GetBeforeId() < 0 {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	items, err := s.repo.FailedWebhookDeliveries(ctx, req.GetTenantId(), req.GetBeforeId())
	if err != nil {
		return nil, fleetRPCError(err)
	}
	out := &corev1.ListFailedWebhookDeliveriesResponse{}
	if len(items) > 50 {
		items = items[:50]
		out.NextId = items[49].ID
	}
	for _, d := range items {
		out.Items = append(out.Items, &corev1.FailedWebhookDelivery{Id: d.ID, AlarmId: d.AlarmID, Event: d.Event, CreatedAt: timestamppb.New(d.CreatedAt)})
	}
	return out, nil
}

func (s *FleetService) RetryWebhookDelivery(ctx context.Context, req *corev1.RetryWebhookDeliveryRequest) (*emptypb.Empty, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || req.GetId() <= 0 {
		return nil, fleetRPCError(productmodel.ErrInvalidInput)
	}
	return &emptypb.Empty{}, fleetRPCError(s.repo.RetryWebhookDelivery(ctx, req.GetTenantId(), req.GetId()))
}

func (s *FleetService) ListTelemetryArchives(ctx context.Context, req *corev1.ArchiveRequest) (*corev1.ArchivePage, error) {
	if !contracts.IsValidTenantID(req.Tenant) || len(req.After) > 256 || req.After != "" && !strings.HasPrefix(req.After, req.Tenant+"/") {
		return nil, status.Error(codes.InvalidArgument, "invalid archive scope")
	}
	items, err := s.repo.ListTelemetryArchives(ctx, req.Tenant, req.After)
	if err != nil {
		return nil, fleetRPCError(err)
	}
	out := &corev1.ArchivePage{}
	for _, a := range items {
		if len(out.Items) == 50 {
			out.Next = out.Items[49].Key
			break
		}
		out.Items = append(out.Items, &corev1.ArchiveEntry{Key: a.Key, Sha256: a.SHA256, Samples: a.Samples, Bytes: a.Bytes, FirstAt: timestamppb.New(a.First), LastAt: timestamppb.New(a.Last), VerifiedAt: timestamppb.New(a.Verified)})
	}
	return out, nil
}

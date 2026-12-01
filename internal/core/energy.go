package core

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"iot/internal/contracts"
	"iot/internal/energy"
	"iot/internal/platform"
	corev1 "iot/proto/core/v1"
)

type EnergyRepository interface {
	AuthenticateDeviceContext(context.Context, string, string, string) bool
	DeviceAccess(context.Context, string, string) (contracts.AccessProfile, error)
	SetDeviceAccess(context.Context, string, string, contracts.AccessProfile) error
	EnergyDevices(context.Context, string, string, string, string) ([]platform.EnergyDevice, error)
	ImportEnergyDevices(context.Context, string, []platform.EnergyRegistration) error
	UpdateEnergyDevice(context.Context, string, string, platform.EnergyDeviceUpdate) error
	EnergyShadow(context.Context, string, string) (platform.EnergyShadow, error)
	SaveEnergyShadow(context.Context, string, string, int64, platform.ShadowSettings, bool) error
	EnergyHistory(context.Context, string, string, string, time.Time, time.Time, bool) ([]platform.EnergyPoint, energy.Metric, error)
	EnergySites(context.Context, string) ([]platform.EnergySite, error)
	EnergyRules(context.Context, string) ([]platform.EnergyRule, error)
	SaveEnergyRule(context.Context, string, platform.EnergyRule) error
	EnergyAlarms(context.Context, string, int64, int64) ([]platform.EnergyAlarm, error)
	ConfirmEnergyAlarm(context.Context, string, int64, string, string) error
}

type EnergyService struct {
	corev1.UnimplementedEnergyServiceServer
	repo EnergyRepository
}

func NewEnergyService(repo EnergyRepository) *EnergyService {
	return &EnergyService{repo: repo}
}

func energyRPCError(err error) error {
	switch {
	case errors.Is(err, energy.ErrInvalidInput), errors.Is(err, platform.ErrReadOnlyProtocol):
		return status.Error(codes.InvalidArgument, "invalid energy input")
	case errors.Is(err, platform.ErrEnergyVersion):
		return status.Error(codes.Aborted, "energy record changed")
	}
	if mapped := mapRepoError(err); status.Code(mapped) != codes.Internal {
		return mapped
	}
	return status.Error(codes.Internal, "energy storage operation failed")
}

func energyMetricToPB(m energy.Metric) *corev1.EnergyMetric {
	return &corev1.EnergyMetric{Key: m.Key, Label: m.Label, Unit: m.Unit, Min: m.Min, Max: m.Max}
}

func (s *EnergyService) ListEnergyModels(context.Context, *emptypb.Empty) (*corev1.ListEnergyModelsResponse, error) {
	models := energy.Models()
	out := make([]*corev1.EnergyModel, 0, len(models))
	for _, model := range models {
		metrics := make([]*corev1.EnergyMetric, 0, len(model.Metrics))
		for _, m := range model.Metrics {
			metrics = append(metrics, energyMetricToPB(m))
		}
		out = append(out, &corev1.EnergyModel{Id: model.ID, Label: model.Label, Version: int32(model.Version), Metrics: metrics})
	}
	return &corev1.ListEnergyModelsResponse{Models: out}, nil
}

func (s *EnergyService) ListEnergyDevices(ctx context.Context, req *corev1.ListEnergyDevicesRequest) (*corev1.ListEnergyDevicesResponse, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || !platform.ValidEnergyFilter(req.GetSiteId()) ||
		!platform.ValidEnergyFilter(req.GetProductId()) || !platform.ValidEnergyFilter(req.GetAfterDeviceId()) {
		return nil, energyRPCError(energy.ErrInvalidInput)
	}
	items, err := s.repo.EnergyDevices(ctx, req.GetTenantId(), req.GetSiteId(), req.GetProductId(), req.GetAfterDeviceId())
	if err != nil {
		return nil, energyRPCError(err)
	}
	out := &corev1.ListEnergyDevicesResponse{}
	if len(items) > 100 {
		items = items[:100]
		out.NextDeviceId = items[99].DeviceID
	}
	for _, d := range items {
		out.Devices = append(out.Devices, &corev1.EnergyDevice{
			DeviceId: d.DeviceID, ProductId: d.ProductID, SiteId: d.SiteID, Lifecycle: d.Lifecycle,
			Revoked: d.Revoked, LastSeenAt: energyTimestamp(d.LastSeen),
		})
	}
	return out, nil
}

func (s *EnergyService) ImportEnergyDevices(ctx context.Context, req *corev1.ImportEnergyDevicesRequest) (*emptypb.Empty, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || len(req.GetDevices()) == 0 || len(req.GetDevices()) > 20 {
		return nil, energyRPCError(energy.ErrInvalidInput)
	}
	items := make([]platform.EnergyRegistration, 0, len(req.GetDevices()))
	for _, d := range req.GetDevices() {
		items = append(items, platform.EnergyRegistration{DeviceID: d.GetDeviceId(), ProductID: d.GetProductId(), SiteID: d.GetSiteId(), Secret: d.GetSecret()})
	}
	return &emptypb.Empty{}, energyRPCError(s.repo.ImportEnergyDevices(ctx, req.GetTenantId(), items))
}

func (s *EnergyService) UpdateEnergyDevice(ctx context.Context, req *corev1.UpdateEnergyDeviceRequest) (*emptypb.Empty, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, energyRPCError(err)
	}
	in := platform.EnergyDeviceUpdate{SiteID: req.SiteId, Lifecycle: req.GetLifecycle(), Secret: req.GetSecret(), Revoke: req.GetRevoke()}
	return &emptypb.Empty{}, energyRPCError(s.repo.UpdateEnergyDevice(ctx, req.GetTenantId(), req.GetDeviceId(), in))
}

func (s *EnergyService) GetDeviceAccess(ctx context.Context, req *corev1.EnergyDeviceRequest) (*corev1.DeviceAccess, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, energyRPCError(err)
	}
	return s.readAccess(ctx, req.GetTenantId(), req.GetDeviceId())
}

func (s *EnergyService) ReadDeviceAccess(ctx context.Context, req *corev1.DeviceEnergyCredentials) (*corev1.DeviceAccess, error) {
	if err := s.authenticateDevice(ctx, req); err != nil {
		return nil, err
	}
	return s.readAccess(ctx, req.GetTenantId(), req.GetDeviceId())
}

func (s *EnergyService) readAccess(ctx context.Context, tenant, device string) (*corev1.DeviceAccess, error) {
	profile, err := s.repo.DeviceAccess(ctx, tenant, device)
	if err != nil {
		return nil, energyRPCError(err)
	}
	out := &corev1.DeviceAccess{ProductId: profile.ProductID, Protocol: profile.Protocol, UnitId: int64(profile.UnitID)}
	for _, r := range profile.Registers {
		out.Registers = append(out.Registers, &corev1.RegisterMapping{Metric: r.Metric, Address: int64(r.Address), Table: r.Table, Encoding: r.Encoding, Scale: r.Scale})
	}
	return out, nil
}

func (s *EnergyService) SetDeviceAccess(ctx context.Context, req *corev1.SetDeviceAccessRequest) (*emptypb.Empty, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, energyRPCError(err)
	}
	profile := req.GetAccess()
	if profile == nil || profile.GetUnitId() < 0 || profile.GetUnitId() > 247 || len(profile.GetRegisters()) > 64 {
		return nil, energyRPCError(energy.ErrInvalidInput)
	}
	in := contracts.AccessProfile{ProductID: profile.GetProductId(), Protocol: profile.GetProtocol(), UnitID: int(profile.GetUnitId())}
	for _, r := range profile.GetRegisters() {
		if r.GetAddress() < 0 || r.GetAddress() > 65535 {
			return nil, energyRPCError(energy.ErrInvalidInput)
		}
		in.Registers = append(in.Registers, contracts.RegisterMapping{Metric: r.GetMetric(), Address: int(r.GetAddress()), Table: r.GetTable(), Encoding: r.GetEncoding(), Scale: r.GetScale()})
	}
	return &emptypb.Empty{}, energyRPCError(s.repo.SetDeviceAccess(ctx, req.GetTenantId(), req.GetDeviceId(), in))
}

func (s *EnergyService) authenticateDevice(ctx context.Context, credential *corev1.DeviceEnergyCredentials) error {
	tenant, device, secret := credential.GetTenantId(), credential.GetDeviceId(), credential.GetSecret()
	if contracts.ValidateDeviceIdentity(tenant, device) != nil || contracts.ValidateDeviceSecret(secret) != nil ||
		!s.repo.AuthenticateDeviceContext(ctx, tenant, device, secret) {
		return status.Error(codes.Unauthenticated, "invalid device credential")
	}
	return nil
}

func (s *EnergyService) GetEnergyShadow(ctx context.Context, req *corev1.EnergyDeviceRequest) (*corev1.EnergyShadow, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, energyRPCError(err)
	}
	record, err := s.repo.EnergyShadow(ctx, req.GetTenantId(), req.GetDeviceId())
	if err != nil {
		return nil, energyRPCError(err)
	}
	desired, err := shadowSettingsToPB(record.Desired)
	if err != nil {
		return nil, energyRPCError(err)
	}
	reported, err := shadowSettingsToPB(record.Reported)
	if err != nil {
		return nil, energyRPCError(err)
	}
	return &corev1.EnergyShadow{Version: record.Version, Desired: desired, ReportedVersion: record.ReportedVersion, Reported: reported, InSync: record.InSync}, nil
}

func shadowSettingsToPB(raw []byte) (*corev1.EnergyShadowSettings, error) {
	var parsed struct {
		ReportIntervalSeconds *int64 `json:"reportIntervalSeconds"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	return &corev1.EnergyShadowSettings{ReportIntervalSeconds: parsed.ReportIntervalSeconds}, nil
}

func (s *EnergyService) SetDesiredEnergyShadow(ctx context.Context, req *corev1.SetDesiredEnergyShadowRequest) (*emptypb.Empty, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, energyRPCError(err)
	}
	interval := req.GetSettings().GetReportIntervalSeconds()
	if req.Version == nil || interval < 1 || interval > 3600 {
		return nil, energyRPCError(energy.ErrInvalidInput)
	}
	return &emptypb.Empty{}, energyRPCError(s.repo.SaveEnergyShadow(ctx, req.GetTenantId(), req.GetDeviceId(), *req.Version, platform.ShadowSettings{ReportIntervalSeconds: int(interval)}, false))
}

func (s *EnergyService) GetEnergyHistory(ctx context.Context, req *corev1.GetEnergyHistoryRequest) (*corev1.GetEnergyHistoryResponse, error) {
	if err := contracts.ValidateDeviceIdentity(req.GetTenantId(), req.GetDeviceId()); err != nil {
		return nil, energyRPCError(err)
	}
	if req.GetFrom().CheckValid() != nil || req.GetTo().CheckValid() != nil {
		return nil, energyRPCError(energy.ErrInvalidInput)
	}
	items, metric, err := s.repo.EnergyHistory(ctx, req.GetTenantId(), req.GetDeviceId(), req.GetMetric(), req.GetFrom().AsTime(), req.GetTo().AsTime(), req.GetReceived())
	if err != nil {
		return nil, energyRPCError(err)
	}
	out := &corev1.GetEnergyHistoryResponse{Metric: energyMetricToPB(metric)}
	for _, p := range items {
		out.Points = append(out.Points, &corev1.EnergyPoint{At: timestamppb.New(p.At), Value: p.Value, Samples: int64(p.Count)})
	}
	return out, nil
}

func (s *EnergyService) ListEnergySites(ctx context.Context, req *corev1.EnergyTenantRequest) (*corev1.ListEnergySitesResponse, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) {
		return nil, energyRPCError(energy.ErrInvalidInput)
	}
	items, err := s.repo.EnergySites(ctx, req.GetTenantId())
	if err != nil {
		return nil, energyRPCError(err)
	}
	out := &corev1.ListEnergySitesResponse{}
	for _, site := range items {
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

func energyRuleToPB(rule platform.EnergyRule) *corev1.EnergyRule {
	return &corev1.EnergyRule{Id: rule.ID, ProductId: rule.ProductID, Metric: rule.Metric, Threshold: rule.Threshold, Direction: rule.Direction, DurationSeconds: int64(rule.DurationSec)}
}

func (s *EnergyService) ListEnergyRules(ctx context.Context, req *corev1.EnergyTenantRequest) (*corev1.ListEnergyRulesResponse, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) {
		return nil, energyRPCError(energy.ErrInvalidInput)
	}
	items, err := s.repo.EnergyRules(ctx, req.GetTenantId())
	if err != nil {
		return nil, energyRPCError(err)
	}
	out := &corev1.ListEnergyRulesResponse{}
	for _, rule := range items {
		out.Rules = append(out.Rules, energyRuleToPB(rule))
	}
	return out, nil
}

func (s *EnergyService) CreateEnergyRule(ctx context.Context, req *corev1.CreateEnergyRuleRequest) (*emptypb.Empty, error) {
	rule := req.GetRule()
	duration := rule.GetDurationSeconds()
	if !contracts.IsValidTenantID(req.GetTenantId()) || duration < 1 || duration > 86400 {
		return nil, energyRPCError(energy.ErrInvalidInput)
	}
	in := platform.EnergyRule{ProductID: rule.GetProductId(), Metric: rule.GetMetric(), Threshold: rule.GetThreshold(), Direction: rule.GetDirection(), DurationSec: int(duration)}
	return &emptypb.Empty{}, energyRPCError(s.repo.SaveEnergyRule(ctx, req.GetTenantId(), in))
}

func (s *EnergyService) ListEnergyAlarms(ctx context.Context, req *corev1.ListEnergyAlarmsRequest) (*corev1.ListEnergyAlarmsResponse, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || req.GetBeforeId() < 0 {
		return nil, energyRPCError(energy.ErrInvalidInput)
	}
	items, err := s.repo.EnergyAlarms(ctx, req.GetTenantId(), 0, req.GetBeforeId())
	if err != nil {
		return nil, energyRPCError(err)
	}
	out := &corev1.ListEnergyAlarmsResponse{}
	if len(items) > 50 {
		items = items[:50]
		out.NextId = items[49].ID
	}
	for _, a := range items {
		out.Alarms = append(out.Alarms, energyAlarmToPB(a))
	}
	return out, nil
}

func (s *EnergyService) GetEnergyAlarm(ctx context.Context, req *corev1.EnergyAlarmRequest) (*corev1.EnergyAlarm, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || req.GetId() <= 0 {
		return nil, energyRPCError(energy.ErrInvalidInput)
	}
	items, err := s.repo.EnergyAlarms(ctx, req.GetTenantId(), req.GetId(), 0)
	if err != nil {
		return nil, energyRPCError(err)
	}
	if len(items) == 0 {
		return nil, energyRPCError(platform.ErrNotFound)
	}
	return energyAlarmToPB(items[0]), nil
}

func (s *EnergyService) ConfirmEnergyAlarm(ctx context.Context, req *corev1.ConfirmEnergyAlarmRequest) (*emptypb.Empty, error) {
	if !contracts.IsValidTenantID(req.GetTenantId()) || req.GetId() <= 0 || strings.TrimSpace(req.GetActor()) == "" {
		return nil, energyRPCError(energy.ErrInvalidInput)
	}
	return &emptypb.Empty{}, energyRPCError(s.repo.ConfirmEnergyAlarm(ctx, req.GetTenantId(), req.GetId(), req.GetActor(), strings.TrimSpace(req.GetNote())))
}

func energyAlarmToPB(a platform.EnergyAlarm) *corev1.EnergyAlarm {
	return &corev1.EnergyAlarm{
		Id: a.ID, DeviceId: a.DeviceID, Rule: energyRuleToPB(a.Rule), OpenedAt: timestamppb.New(a.Opened), Value: a.Value,
		ConfirmedAt: energyTimestamp(a.Confirmed), ConfirmedBy: a.ConfirmedBy, Note: a.Note, RecoveredAt: energyTimestamp(a.Recovered),
	}
}

func energyTimestamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

package console

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"iot/internal/contracts"
	"iot/internal/energy"
	"iot/internal/platform"
	corev1 "iot/proto/core/v1"
)

func mapEnergy[From, To any](items []From, convert func(From) To) []To {
	result := make([]To, 0, len(items))
	for _, item := range items {
		result = append(result, convert(item))
	}
	return result
}

func energyTime(at *timestamppb.Timestamp) *time.Time {
	if at == nil {
		return nil
	}
	value := at.AsTime()
	return &value
}

func energyMetric(m *corev1.EnergyMetric) energy.Metric {
	return energy.Metric{Key: m.GetKey(), Label: m.GetLabel(), Unit: m.GetUnit(), Min: m.GetMin(), Max: m.GetMax()}
}

func energyModel(m *corev1.EnergyModel) energy.Model {
	return energy.Model{ID: m.GetId(), Label: m.GetLabel(), Version: int(m.GetVersion()), Metrics: mapEnergy(m.GetMetrics(), energyMetric)}
}

func energyDevice(d *corev1.EnergyDevice) platform.EnergyDevice {
	return platform.EnergyDevice{
		DeviceID: d.GetDeviceId(), ProductID: d.GetProductId(), SiteID: d.GetSiteId(),
		Lifecycle: d.GetLifecycle(), Revoked: d.GetRevoked(), LastSeen: energyTime(d.GetLastSeenAt()),
	}
}

func accessProfile(a *corev1.DeviceAccess) contracts.AccessProfile {
	out := contracts.AccessProfile{ProductID: a.GetProductId(), Protocol: a.GetProtocol(), UnitID: int(a.GetUnitId())}
	out.Registers = mapEnergy(a.GetRegisters(), func(r *corev1.RegisterMapping) contracts.RegisterMapping {
		return contracts.RegisterMapping{Metric: r.GetMetric(), Address: int(r.GetAddress()), Table: r.GetTable(), Encoding: r.GetEncoding(), Scale: r.GetScale()}
	})
	return out
}

func accessProfileToPB(a contracts.AccessProfile) *corev1.DeviceAccess {
	out := &corev1.DeviceAccess{ProductId: a.ProductID, Protocol: a.Protocol, UnitId: int64(a.UnitID)}
	out.Registers = mapEnergy(a.Registers, func(r contracts.RegisterMapping) *corev1.RegisterMapping {
		return &corev1.RegisterMapping{Metric: r.Metric, Address: int64(r.Address), Table: r.Table, Encoding: r.Encoding, Scale: r.Scale}
	})
	return out
}

type energyShadowSettings struct {
	ReportIntervalSeconds *int64 `json:"reportIntervalSeconds,omitempty"`
}

type energyShadow struct {
	Version         int64                `json:"version"`
	Desired         energyShadowSettings `json:"desired"`
	ReportedVersion int64                `json:"reportedVersion"`
	Reported        energyShadowSettings `json:"reported"`
	InSync          bool                 `json:"inSync"`
}

func shadowView(s *corev1.EnergyShadow) energyShadow {
	return energyShadow{
		Version: s.GetVersion(), Desired: shadowSettings(s.GetDesired()),
		ReportedVersion: s.GetReportedVersion(), Reported: shadowSettings(s.GetReported()),
		InSync: s.GetInSync(),
	}
}

func shadowSettings(s *corev1.EnergyShadowSettings) energyShadowSettings {
	if s == nil {
		return energyShadowSettings{}
	}
	return energyShadowSettings{ReportIntervalSeconds: s.ReportIntervalSeconds}
}

func energyPoint(p *corev1.EnergyPoint) platform.EnergyPoint {
	return platform.EnergyPoint{At: p.GetAt().AsTime(), Value: p.GetValue(), Count: int(p.GetSamples())}
}

func energySite(s *corev1.EnergySite) platform.EnergySite {
	metrics := make(map[string]platform.SiteMetric, len(s.GetMetrics()))
	for key, metric := range s.GetMetrics() {
		metrics[key] = platform.SiteMetric{Value: metric.Value, FreshDevices: int(metric.GetFreshDevices()), StaleDevices: int(metric.GetStaleDevices())}
	}
	return platform.EnergySite{
		SiteID: s.GetSiteId(), ProductID: s.GetProductId(), Devices: int(s.GetDevices()), Metrics: metrics,
	}
}

func energyRule(r *corev1.EnergyRule) platform.EnergyRule {
	return platform.EnergyRule{
		ID: r.GetId(), ProductID: r.GetProductId(), Metric: r.GetMetric(), Threshold: r.GetThreshold(),
		Direction: r.GetDirection(), DurationSec: int(r.GetDurationSeconds()),
	}
}

func energyAlarm(a *corev1.EnergyAlarm) platform.EnergyAlarm {
	return platform.EnergyAlarm{
		ID: a.GetId(), DeviceID: a.GetDeviceId(), Rule: energyRule(a.GetRule()), Opened: a.GetOpenedAt().AsTime(),
		Value: a.Value, Confirmed: energyTime(a.GetConfirmedAt()), ConfirmedBy: a.GetConfirmedBy(), Note: a.GetNote(),
		Recovered: energyTime(a.GetRecoveredAt()),
	}
}

package console

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"iot/internal/platform"
	"iot/internal/productmodel"
	corev1 "iot/proto/core/v1"
)

func fleetTime(at *timestamppb.Timestamp) *time.Time {
	if at == nil {
		return nil
	}
	value := at.AsTime()
	return &value
}

func fleetMetric(m *corev1.FleetMetric) productmodel.Metric {
	return productmodel.Metric{Key: m.GetKey(), Label: m.GetLabel(), Unit: m.GetUnit(), Min: m.GetMin(), Max: m.GetMax()}
}

func fleetModel(m *corev1.FleetModel) productmodel.Model {
	return productmodel.Model{ID: m.GetId(), Label: m.GetLabel(), Version: int(m.GetVersion()), Metrics: mapItems(m.GetMetrics(), fleetMetric)}
}

func fleetDevice(d *corev1.FleetDevice) platform.FleetDevice {
	return platform.FleetDevice{
		DeviceID: d.GetDeviceId(), ProductID: d.GetProductId(), SiteID: d.GetSiteId(), ModelVersion: int(d.GetModelVersion()),
		Lifecycle: d.GetLifecycle(), Revoked: d.GetRevoked(), LastSeen: fleetTime(d.GetLastSeenAt()),
	}
}

type fleetShadowSettings struct {
	ReportIntervalSeconds *int64 `json:"reportIntervalSeconds,omitempty"`
}

type fleetShadow struct {
	Version         int64               `json:"version"`
	Desired         fleetShadowSettings `json:"desired"`
	ReportedVersion int64               `json:"reportedVersion"`
	Reported        fleetShadowSettings `json:"reported"`
	InSync          bool                `json:"inSync"`
}

func shadowView(s *corev1.FleetShadow) fleetShadow {
	return fleetShadow{
		Version: s.GetVersion(), Desired: shadowSettings(s.GetDesired()),
		ReportedVersion: s.GetReportedVersion(), Reported: shadowSettings(s.GetReported()),
		InSync: s.GetInSync(),
	}
}

func shadowSettings(s *corev1.FleetShadowSettings) fleetShadowSettings {
	if s == nil {
		return fleetShadowSettings{}
	}
	return fleetShadowSettings{ReportIntervalSeconds: s.ReportIntervalSeconds}
}

func fleetPoint(p *corev1.FleetPoint) platform.FleetPoint {
	return platform.FleetPoint{At: p.GetAt().AsTime(), Value: p.GetValue(), Count: int(p.GetSamples())}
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

func fleetRule(r *corev1.FleetRule) platform.FleetRule {
	return platform.FleetRule{
		ID: r.GetId(), ProductID: r.GetProductId(), ModelVersion: int(r.GetModelVersion()), Metric: r.GetMetric(), Threshold: r.GetThreshold(),
		Direction: r.GetDirection(), DurationSec: int(r.GetDurationSeconds()),
	}
}

func fleetAlarm(a *corev1.FleetAlarm) platform.FleetAlarm {
	return platform.FleetAlarm{
		ID: a.GetId(), DeviceID: a.GetDeviceId(), Rule: fleetRule(a.GetRule()), Opened: a.GetOpenedAt().AsTime(),
		Value: a.Value, Confirmed: fleetTime(a.GetConfirmedAt()), ConfirmedBy: a.GetConfirmedBy(), Note: a.GetNote(),
		Recovered: fleetTime(a.GetRecoveredAt()),
	}
}

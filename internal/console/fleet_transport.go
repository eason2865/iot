package console

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"iot/internal/alarm"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/energy"
	"iot/internal/readmodel"
	"iot/internal/telemetry"
	corev1 "iot/proto/core/v1"
)

func fleetTime(at *timestamppb.Timestamp) *time.Time {
	if at == nil {
		return nil
	}
	value := at.AsTime()
	return &value
}

func fleetDevice(d *corev1.FleetDevice) device.Profile {
	return device.Profile{
		DeviceID: d.GetDeviceId(), ProductID: d.GetProductId(), SiteID: d.GetSiteId(), ModelVersion: int(d.GetModelVersion()),
		Revision: d.GetRevision(), Lifecycle: d.GetLifecycle(), Revoked: d.GetRevoked(), LastSeen: fleetTime(d.GetLastSeenAt()),
	}
}

func shadowView(s *corev1.FleetShadow) contracts.DeviceShadow {
	return contracts.DeviceShadow{
		Version: s.GetVersion(), Desired: shadowSettings(s.GetDesired()),
		ReportedVersion: s.GetReportedVersion(), Reported: shadowSettings(s.GetReported()),
		InSync: s.GetInSync(),
	}
}

func shadowSettings(s *corev1.FleetShadowSettings) contracts.ShadowSettings {
	if s == nil {
		return contracts.ShadowSettings{}
	}
	return contracts.ShadowSettings{ReportIntervalSeconds: s.ReportIntervalSeconds}
}

func fleetPoint(p *corev1.FleetPoint) telemetry.Point {
	return telemetry.Point{At: p.GetAt().AsTime(), Value: p.GetValue(), Count: int(p.GetSamples())}
}

func energySite(s *corev1.EnergySite) energy.Site {
	metrics := make(map[string]energy.SiteMetric, len(s.GetMetrics()))
	for key, metric := range s.GetMetrics() {
		metrics[key] = energy.SiteMetric{Value: metric.Value, FreshDevices: int(metric.GetFreshDevices()), StaleDevices: int(metric.GetStaleDevices())}
	}
	return energy.Site{
		SiteID: s.GetSiteId(), ProductID: s.GetProductId(), Devices: int(s.GetDevices()), Metrics: metrics,
	}
}

func fleetRule(r *corev1.FleetRule) alarm.Rule {
	return alarm.Rule{
		ID: r.GetId(), ProductID: r.GetProductId(), ModelVersion: int(r.GetModelVersion()), Metric: r.GetMetric(), Threshold: r.GetThreshold(),
		Direction: r.GetDirection(), DurationSec: int(r.GetDurationSeconds()),
	}
}

func fleetAlarm(a *corev1.FleetAlarm) readmodel.FleetAlarm {
	return readmodel.FleetAlarm{
		ID: a.GetId(), DeviceID: a.GetDeviceId(), Rule: fleetRule(a.GetRule()), Opened: a.GetOpenedAt().AsTime(),
		Value: a.Value, Confirmed: fleetTime(a.GetConfirmedAt()), ConfirmedBy: a.GetConfirmedBy(), Note: a.GetNote(),
		Recovered: fleetTime(a.GetRecoveredAt()), Retired: fleetTime(a.GetRetiredAt()),
	}
}

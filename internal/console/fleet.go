package console

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"iot/internal/alarm"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/fleetwire"
	"iot/internal/managementwire"
	"iot/internal/productmodel"
	"iot/internal/readmodel"
	"iot/internal/telemetry"
	corev1 "iot/proto/core/v1"
)

const historyTimeout = 8 * time.Second

const fleetPrefix = "/console/api/tenants/{tenant}/fleet"

func (g *gateway) registerFleet() {
	read := allow("fleet:view")
	deviceDetail := allow("device:view", "fleet:view")

	g.fleetRoute("GET", "/archives", auditRule{}, read, func(w http.ResponseWriter, r *http.Request) {
		out, err := g.fleet.ListTelemetryArchives(r.Context(), &corev1.ArchiveRequest{Tenant: r.PathValue("tenant"), After: r.URL.Query().Get("after")})
		protoResult(w, out, err)
	})
	g.fleetRoute("GET", "/models", auditRule{}, read, g.fleetModels)
	g.fleetRoute("GET", "/models/{product}/versions/{version}", auditRule{}, deviceDetail, g.getFleetModel)
	g.fleetRoute("POST", "/models", auditRule{action: "fleet.model.publish", field: "id", limit: tenantRequestLimit}, allow("model:publish"), g.publishFleetModel)
	g.fleetRoute("GET", "/devices", auditRule{}, read, g.fleetDevices)
	g.fleetRoute("POST", "/devices/import", auditRule{action: "fleet.import"}, allow("device:import"), g.importFleetDevices)
	g.fleetRoute("GET", "/devices/{device}", auditRule{}, deviceDetail, g.readFleetDevice)
	g.fleetRoute("PATCH", "/devices/{device}", auditRule{action: "fleet.device.update", path: "device"}, allow("device:site", "device:enable", "device:disable", "device:retire", "device:rotate-secret", "device:revoke"), g.updateFleetDevice)
	g.fleetRoute("GET", "/devices/{device}/shadow", auditRule{}, read, g.readShadow)
	g.fleetRoute("PUT", "/devices/{device}/shadow", auditRule{action: "fleet.shadow.update", path: "device"}, allow("shadow:update"), g.writeShadow)
	g.tenantRoute("GET", fleetPrefix+"/devices/{device}/history", auditRule{}, read, g.fleetHistory, historyTimeout+2*time.Second)
	g.fleetRoute("GET", "/sites", auditRule{}, read, g.energySites)
	g.fleetRoute("GET", "/rules", auditRule{}, read, g.fleetRules)
	g.fleetRoute("POST", "/rules", auditRule{action: "fleet.rule.create", classify: fleetRuleIntent, limit: tenantRequestLimit}, allow("alarm:rule:create", "alarm:rule:update"), g.addFleetRule)
	g.fleetRoute("GET", "/webhook-failures", auditRule{}, read, g.failedWebhookDeliveries)
	g.fleetRoute("POST", "/webhook-failures/{delivery}/retries", auditRule{action: "fleet.webhook.retry", path: "delivery"}, allow("webhook:retry"), g.retryWebhookDelivery)
	g.fleetRoute("GET", "/alarms", auditRule{}, read, g.fleetAlarms)
	g.fleetRoute("GET", "/alarms/{alarm}", auditRule{}, read, g.getFleetAlarm)
	g.fleetRoute("POST", "/alarms/{alarm}/confirmation", auditRule{action: "fleet.alarm.confirm", path: "alarm"}, allow("alarm:confirm"), g.confirmFleetAlarm)
	g.tenantRoute("POST", fleetPrefix+"/alarms/{alarm}/analysis", auditRule{action: "fleet.alarm.analysis", path: "alarm"}, allow("alarm:analyze"), g.analyzeFleetAlarm, agentWriteTimeout)
}

func (g *gateway) fleetRoute(method, path string, audit auditRule, allowed func(Grant) bool, handle http.HandlerFunc) {
	g.tenantRoute(method, fleetPrefix+path, audit, allowed, handle)
}

func fleetDeviceRequest(r *http.Request) *corev1.FleetDeviceRequest {
	return &corev1.FleetDeviceRequest{TenantId: r.PathValue("tenant"), DeviceId: r.PathValue("device")}
}

func (g *gateway) fleetModels(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var version int64
	if q.Has("afterVersion") {
		var err error
		version, err = strconv.ParseInt(q.Get("afterVersion"), 10, 32)
		if err != nil || version < 1 {
			invalidTenantRequest(w)
			return
		}
	}
	response, err := g.fleet.ListFleetModels(r.Context(), &corev1.ListFleetModelsRequest{TenantId: r.PathValue("tenant"), ProductId: q.Get("product"), AfterProduct: q.Get("afterProduct"), AfterVersion: int32(version)})
	items := mapItems(response.GetModels(), func(m *corev1.FleetModelSummary) readmodel.ModelSummary {
		return readmodel.ModelSummary{ID: m.Id, Label: m.Label, Version: int(m.Version), MetricLabels: m.GetMetricLabels(), SupportsOTA: m.GetSupportsOta()}
	})
	tenantResult(w, map[string]any{"items": items, "hasMore": response.GetHasMore()}, err)
}

func (g *gateway) getFleetModel(w http.ResponseWriter, r *http.Request) {
	v, err := strconv.ParseInt(r.PathValue("version"), 10, 32)
	if err != nil || v < 1 {
		invalidTenantRequest(w)
		return
	}
	m, err := g.fleet.GetFleetModel(r.Context(), &corev1.FleetModelRequest{TenantId: r.PathValue("tenant"), ProductId: r.PathValue("product"), Version: int32(v)})
	if err != nil {
		tenantRPCError(w, err)
		return
	}
	reply(w, fleetwire.Decode(m))
}

func (g *gateway) getFleetAlarm(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("alarm"), 10, 64)
	if err != nil || id < 1 {
		invalidTenantRequest(w)
		return
	}
	a, err := g.fleet.GetFleetAlarm(r.Context(), &corev1.FleetAlarmRequest{TenantId: r.PathValue("tenant"), Id: id})
	if err != nil {
		tenantRPCError(w, err)
		return
	}
	reply(w, fleetAlarm(a))
}

func (g *gateway) publishFleetModel(w http.ResponseWriter, r *http.Request) {
	var input productmodel.Model
	if !decodeTenantRequest(w, r, &input) {
		return
	}
	if err := input.Validate(); err != nil {
		invalidTenantRequest(w)
		return
	}
	model := fleetwire.Encode(input)
	_, err := g.fleet.PublishFleetModel(r.Context(), &corev1.PublishFleetModelRequest{TenantId: r.PathValue("tenant"), Model: model})
	tenantResult(w, nil, err)
}

func (g *gateway) fleetDevices(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	response, err := g.fleet.ListFleetDevices(r.Context(), &corev1.ListFleetDevicesRequest{
		TenantId: r.PathValue("tenant"), SiteId: query.Get("site"), ProductId: query.Get("product"), AfterDeviceId: query.Get("after"),
	})
	tenantResult(w, map[string]any{"items": mapItems(response.GetDevices(), fleetDevice), "next": response.GetNextDeviceId()}, err)
}

func (g *gateway) readFleetDevice(w http.ResponseWriter, r *http.Request) {
	item, err := g.fleet.GetFleetDevice(r.Context(), fleetDeviceRequest(r))
	tenantResult(w, fleetDevice(item), err)
}

func (g *gateway) importFleetDevices(w http.ResponseWriter, r *http.Request) {
	reader := csv.NewReader(http.MaxBytesReader(w, r.Body, 16<<10))
	reader.FieldsPerRecord = 4
	columns, err := reader.Read()
	if err != nil || strings.Join(columns, ",") != "deviceId,productId,siteId,secret" {
		invalidTenantRequest(w)
		return
	}
	request := &corev1.ImportFleetDevicesRequest{TenantId: r.PathValue("tenant")}
	for {
		row, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || len(request.Devices) == 20 {
			invalidTenantRequest(w)
			return
		}
		request.Devices = append(request.Devices, &corev1.FleetRegistration{DeviceId: row[0], ProductId: row[1], SiteId: row[2], Secret: row[3]})
	}
	_, err = g.fleet.ImportFleetDevices(r.Context(), request)
	tenantResult(w, nil, err)
}

func (g *gateway) updateFleetDevice(w http.ResponseWriter, r *http.Request) {
	var input device.Update
	if decodeTenantRequest(w, r, &input) {
		// A single PATCH can request several changes. Authorize every field
		// before forwarding any of them to Core.
		if input.SiteID != nil && !requirePermission(w, r, "device:site") ||
			input.Secret != "" && !requirePermission(w, r, "device:rotate-secret") ||
			input.Revoke && !requirePermission(w, r, "device:revoke") {
			return
		}
		if input.Lifecycle != "" {
			id := map[string]string{"active": "device:enable", "disabled": "device:disable", "retired": "device:retire"}[input.Lifecycle]
			if id == "" {
				invalidTenantRequest(w)
				return
			}
			if !requirePermission(w, r, id) {
				return
			}
		}
		_, err := g.fleet.UpdateFleetDevice(r.Context(), &corev1.UpdateFleetDeviceRequest{
			TenantId: r.PathValue("tenant"), DeviceId: r.PathValue("device"), SiteId: input.SiteID,
			Revision: input.Revision, Lifecycle: input.Lifecycle, Secret: input.Secret, Revoke: input.Revoke,
		})
		tenantResult(w, nil, err)
	}
}

func (g *gateway) readShadow(w http.ResponseWriter, r *http.Request) {
	item, err := g.fleet.GetFleetShadow(r.Context(), fleetDeviceRequest(r))
	if err != nil {
		tenantRPCError(w, err)
		return
	}
	reply(w, shadowView(item))
}

func (g *gateway) writeShadow(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Version  *int64                   `json:"version"`
		Settings contracts.ShadowSettings `json:"settings"`
	}
	if !decodeTenantRequest(w, r, &input) {
		return
	}
	_, err := g.fleet.SetDesiredFleetShadow(r.Context(), &corev1.SetDesiredFleetShadowRequest{
		TenantId: r.PathValue("tenant"), DeviceId: r.PathValue("device"), Version: input.Version,
		Settings: &corev1.FleetShadowSettings{ReportIntervalSeconds: input.Settings.ReportIntervalSeconds},
	})
	tenantResult(w, nil, err)
}

func (g *gateway) fleetHistory(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	from, err := time.Parse(time.RFC3339Nano, q.Get("from"))
	to, endErr := time.Parse(time.RFC3339Nano, q.Get("to"))
	format := q.Get("format")
	if format == "csv" && !requirePermission(w, r, "history:export") {
		return
	}
	clock := q.Get("clock")
	if err != nil || endErr != nil || (format != "" && format != "csv") || (clock != "" && clock != "received") {
		invalidTenantRequest(w)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), historyTimeout)
	defer cancel()
	response, err := g.fleet.GetFleetHistory(ctx, &corev1.GetFleetHistoryRequest{
		TenantId: r.PathValue("tenant"), DeviceId: r.PathValue("device"), Metric: q.Get("metric"),
		From: timestamppb.New(from), To: timestamppb.New(to), Received: clock == "received",
	}, managementwire.WithCallTimeout(historyTimeout))
	if err != nil {
		tenantRPCError(w, err)
		return
	}
	metric := fleetwire.DecodeMetric(response.GetMetric())
	points := mapItems(response.GetPoints(), fleetPoint)
	if format == "csv" {
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="fleet-history.csv"`)
		writer := csv.NewWriter(w)
		_ = writer.Write([]string{"timestamp_utc", "metric", "unit", "average", "samples"})
		for _, p := range points {
			_ = writer.Write([]string{p.At.Format(time.RFC3339Nano), metric.Key, metric.Unit, strconv.FormatFloat(p.Value, 'f', -1, 64), strconv.Itoa(p.Count)})
		}
		writer.Flush()
		return
	}
	reply(w, map[string]any{"metric": metric, "points": points, "bucketMs": telemetry.HistoryWidth(from, to).Milliseconds()})
}

func (g *gateway) energySites(w http.ResponseWriter, r *http.Request) {
	response, err := g.fleet.ListEnergySites(r.Context(), &corev1.ListEnergySitesRequest{TenantId: r.PathValue("tenant"), AfterSite: r.URL.Query().Get("afterSite"), AfterProduct: r.URL.Query().Get("afterProduct")})
	tenantResult(w, map[string]any{"items": mapItems(response.GetSites(), energySite), "hasMore": response.GetHasMore()}, err)
}

func fleetCursor(id int64) string {
	if id <= 0 {
		return ""
	}
	return strconv.FormatInt(id, 10)
}

func (g *gateway) fleetRules(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	req := &corev1.ListFleetRulesRequest{TenantId: r.PathValue("tenant"), ProductId: query.Get("productId"), Metric: query.Get("metric")}
	if query.Has("after") {
		id, err := strconv.ParseInt(query.Get("after"), 10, 64)
		if err != nil || id <= 0 {
			invalidTenantRequest(w)
			return
		}
		req.AfterId = id
	}
	if query.Has("modelVersion") {
		v, err := strconv.ParseInt(query.Get("modelVersion"), 10, 32)
		if err != nil || v <= 0 {
			invalidTenantRequest(w)
			return
		}
		req.ModelVersion = int32(v)
	}
	response, err := g.fleet.ListFleetRules(r.Context(), req)
	next := fleetCursor(response.GetNextId())
	tenantResult(w, map[string]any{"items": mapItems(response.GetRules(), fleetRule), "next": next}, err)
}

type fleetRuleInput struct {
	alarm.Rule
	ReplacesID int64 `json:"replacesId,string"`
}

func fleetRuleIntent(raw []byte) (action, target string) {
	var rule fleetRuleInput
	if json.Unmarshal(raw, &rule) == nil && rule.ReplacesID != 0 {
		return "fleet.rule.update", strconv.FormatInt(rule.ReplacesID, 10)
	}
	return "fleet.rule.create", ""
}

func (g *gateway) addFleetRule(w http.ResponseWriter, r *http.Request) {
	var rule fleetRuleInput
	if decodeTenantRequest(w, r, &rule) {
		permission := "alarm:rule:create"
		if rule.ReplacesID != 0 {
			permission = "alarm:rule:update"
		}
		if !requirePermission(w, r, permission) {
			return
		}
		if rule.ModelVersion < 0 || rule.ModelVersion > math.MaxInt32 {
			invalidTenantRequest(w)
			return
		}
		_, err := g.fleet.CreateFleetRule(r.Context(), &corev1.CreateFleetRuleRequest{
			TenantId:   r.PathValue("tenant"),
			ReplacesId: rule.ReplacesID, Rule: &corev1.FleetRule{
				ProductId: rule.ProductID, ModelVersion: int32(rule.ModelVersion), Metric: rule.Metric, Threshold: rule.Threshold,
				Direction: rule.Direction, DurationSeconds: int64(rule.DurationSec),
			},
		})
		tenantResult(w, nil, err)
	}
}

func (g *gateway) fleetAlarms(w http.ResponseWriter, r *http.Request) {
	before := int64(0)
	if raw := r.URL.Query().Get("before"); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || value < 1 {
			invalidTenantRequest(w)
			return
		}
		before = value
	}
	response, err := g.fleet.ListFleetAlarms(r.Context(), &corev1.ListFleetAlarmsRequest{TenantId: r.PathValue("tenant"), BeforeId: before})
	tenantResult(w, map[string]any{"items": mapItems(response.GetAlarms(), fleetAlarm), "next": fleetCursor(response.GetNextId())}, err)
}

func (g *gateway) confirmFleetAlarm(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("alarm"), 10, 64)
	if err != nil || id <= 0 {
		invalidTenantRequest(w)
		return
	}
	var input struct {
		Note string `json:"note"`
	}
	if decodeTenantRequest(w, r, &input) {
		_, err := g.fleet.ConfirmFleetAlarm(r.Context(), &corev1.ConfirmFleetAlarmRequest{
			TenantId: r.PathValue("tenant"), Id: id, Actor: current(r).name, Note: input.Note,
		})
		tenantResult(w, nil, err)
	}
}

func (g *gateway) analyzeFleetAlarm(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("alarm"), 10, 64)
	if err != nil || id <= 0 {
		invalidTenantRequest(w)
		return
	}
	if !g.alertsAvailable() {
		http.Error(w, "尚未配置运维 Agent 的控制台凭据", http.StatusServiceUnavailable)
		return
	}
	var input struct {
		Question string `json:"question"`
	}
	if !decodeTenantRequest(w, r, &input) {
		return
	}
	if len(input.Question) > 1200 {
		invalidTenantRequest(w)
		return
	}
	tenant := r.PathValue("tenant")
	record, err := g.fleet.GetFleetAlarm(r.Context(), &corev1.FleetAlarmRequest{TenantId: tenant, Id: id})
	if err != nil {
		tenantRPCError(w, err)
		return
	}
	alarm := fleetAlarm(record)
	// Send numeric evidence for this alarm, never full device payloads or operator notes.
	alarm.Note, alarm.ConfirmedBy = "", ""
	var points []telemetry.Point
	if alarm.Rule.Metric != "offline" {
		response, err := g.fleet.GetFleetHistory(r.Context(), &corev1.GetFleetHistoryRequest{
			TenantId: tenant, DeviceId: alarm.DeviceID, Metric: alarm.Rule.Metric, Received: true,
			From: timestamppb.New(alarm.Opened.Add(-15 * time.Minute)), To: timestamppb.New(alarm.Opened.Add(15 * time.Minute)),
		})
		if err != nil {
			tenantRPCError(w, err)
			return
		}
		points = mapItems(response.GetPoints(), fleetPoint)
	}
	body, _ := json.Marshal(map[string]any{"question": strings.TrimSpace(input.Question), "alarm": alarm, "measurements": points})
	request, err := http.NewRequestWithContext(r.Context(), http.MethodPost, g.agent+"/api/v1/fleet/analyses", bytes.NewReader(body))
	if err != nil {
		tenantRPCError(w, err)
		return
	}
	request.Header.Set("Accept-Language", consoleLanguage(r))
	request.Header.Set("Authorization", "Bearer "+g.AlertToken)
	request.Header.Set("Content-Type", "application/json")
	g.forwardAgent(w, request)
}

func (g *gateway) failedWebhookDeliveries(w http.ResponseWriter, r *http.Request) {
	var before int64
	if raw := r.URL.Query().Get("before"); raw != "" {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 {
			invalidTenantRequest(w)
			return
		}
		before = id
	}
	page, err := g.fleet.ListFailedWebhookDeliveries(r.Context(), &corev1.ListFailedWebhookDeliveriesRequest{TenantId: r.PathValue("tenant"), BeforeId: before})
	items := mapItems(page.GetItems(), func(d *corev1.FailedWebhookDelivery) map[string]any {
		return map[string]any{"id": strconv.FormatInt(d.GetId(), 10), "alarmId": strconv.FormatInt(d.GetAlarmId(), 10), "event": d.GetEvent(), "createdAt": d.GetCreatedAt().AsTime()}
	})
	next := fleetCursor(page.GetNextId())
	tenantResult(w, map[string]any{"items": items, "next": next}, err)
}

func (g *gateway) retryWebhookDelivery(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("delivery"), 10, 64)
	if err != nil || id <= 0 {
		invalidTenantRequest(w)
		return
	}
	_, err = g.fleet.RetryWebhookDelivery(r.Context(), &corev1.RetryWebhookDeliveryRequest{TenantId: r.PathValue("tenant"), Id: id})
	tenantResult(w, nil, err)
}

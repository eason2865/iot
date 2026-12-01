package console

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"iot/internal/contracts"
	"iot/internal/platform"
	corev1 "iot/proto/core/v1"
)

const energyPrefix = "/console/api/tenants/{tenant}/energy"

func (g *gateway) registerEnergy() {
	read := func(_ Grant) bool { return true }
	manage := func(grant Grant) bool { return grant.RegisterDevices }
	write := func(grant Grant) bool { return grant.Write }
	diagnose := func(grant Grant) bool { return grant.Diagnose }

	g.energyRoute("GET", "/models", "", read, g.energyModels)
	g.energyRoute("GET", "/devices", "", read, g.energyDevices)
	g.energyRoute("POST", "/devices/import", "energy.import", manage, g.importEnergyDevices)
	g.energyRoute("PATCH", "/devices/{device}", "energy.device.update", manage, g.updateEnergyDevice)
	g.energyRoute("GET", "/devices/{device}/access", "", read, g.readEnergyAccess)
	g.energyRoute("PUT", "/devices/{device}/access", "energy.access.update", manage, g.writeEnergyAccess)
	g.energyRoute("GET", "/devices/{device}/shadow", "", read, g.readShadow)
	g.energyRoute("PUT", "/devices/{device}/shadow", "energy.shadow.update", write, g.writeShadow)
	g.energyRoute("GET", "/devices/{device}/history", "", read, g.energyHistory)
	g.energyRoute("GET", "/sites", "", read, g.energySites)
	g.energyRoute("GET", "/rules", "", read, g.energyRules)
	g.energyRoute("POST", "/rules", "energy.rule.create", write, g.addEnergyRule)
	g.energyRoute("GET", "/alarms", "", read, g.energyAlarms)
	g.energyRoute("POST", "/alarms/{alarm}/confirmation", "energy.alarm.confirm", write, g.confirmEnergyAlarm)
	g.energyRoute("POST", "/alarms/{alarm}/analysis", "energy.alarm.analysis", diagnose, g.analyzeEnergyAlarm)
}

func (g *gateway) energyRoute(method, path, action string, allowed func(Grant) bool, handle http.HandlerFunc) {
	if action != "" && g.db != nil {
		handle = g.audited(action, handle)
	}
	g.mux.HandleFunc(method+" "+energyPrefix+path, func(w http.ResponseWriter, r *http.Request) {
		grant, ok := current(r).Tenants[r.PathValue("tenant")]
		if !ok || !allowed(grant) {
			http.Error(w, "没有此操作权限", http.StatusForbidden)
			return
		}
		if action == "energy.alarm.analysis" && !g.extendAgentDeadline(w) {
			return
		}
		handle(w, r)
	})
}

func energyInputError(w http.ResponseWriter) {
	http.Error(w, "参数不符合能源模型或操作范围", http.StatusBadRequest)
}

func energyError(w http.ResponseWriter, err error) {
	switch status.Code(err) {
	case codes.InvalidArgument:
		energyInputError(w)
	case codes.Unauthenticated:
		w.Header().Set("WWW-Authenticate", `Basic realm="iot-device"`)
		http.Error(w, "设备凭据无效", http.StatusUnauthorized)
	case codes.NotFound:
		http.Error(w, "设备或告警不存在", http.StatusNotFound)
	case codes.AlreadyExists, codes.Aborted:
		http.Error(w, "记录已存在或已更新，请刷新后重试", http.StatusConflict)
	default:
		http.Error(w, "能源数据暂不可用", http.StatusServiceUnavailable)
	}
}

func energyResult(w http.ResponseWriter, value any, err error) {
	if err != nil {
		energyError(w, err)
		return
	}
	if value == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	reply(w, value)
}

func decodeEnergy(w http.ResponseWriter, r *http.Request, out any) bool {
	if err := contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, 64<<10), out); err != nil {
		energyInputError(w)
		return false
	}
	return true
}

func energyTenant(r *http.Request) *corev1.EnergyTenantRequest {
	return &corev1.EnergyTenantRequest{TenantId: r.PathValue("tenant")}
}

func energyDeviceRequest(r *http.Request) *corev1.EnergyDeviceRequest {
	return &corev1.EnergyDeviceRequest{TenantId: r.PathValue("tenant"), DeviceId: r.PathValue("device")}
}

func (g *gateway) energyModels(w http.ResponseWriter, r *http.Request) {
	response, err := g.energy.ListEnergyModels(r.Context(), &emptypb.Empty{})
	energyResult(w, mapEnergy(response.GetModels(), energyModel), err)
}

func (g *gateway) energyDevices(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	response, err := g.energy.ListEnergyDevices(r.Context(), &corev1.ListEnergyDevicesRequest{
		TenantId: r.PathValue("tenant"), SiteId: query.Get("site"), ProductId: query.Get("product"), AfterDeviceId: query.Get("after"),
	})
	energyResult(w, map[string]any{"items": mapEnergy(response.GetDevices(), energyDevice), "next": response.GetNextDeviceId()}, err)
}

func (g *gateway) importEnergyDevices(w http.ResponseWriter, r *http.Request) {
	reader := csv.NewReader(http.MaxBytesReader(w, r.Body, 16<<10))
	reader.FieldsPerRecord = 4
	columns, err := reader.Read()
	if err != nil || strings.Join(columns, ",") != "deviceId,productId,siteId,secret" {
		energyInputError(w)
		return
	}
	request := &corev1.ImportEnergyDevicesRequest{TenantId: r.PathValue("tenant")}
	for {
		row, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || len(request.Devices) == 20 {
			energyInputError(w)
			return
		}
		request.Devices = append(request.Devices, &corev1.EnergyRegistration{DeviceId: row[0], ProductId: row[1], SiteId: row[2], Secret: row[3]})
	}
	_, err = g.energy.ImportEnergyDevices(r.Context(), request)
	energyResult(w, nil, err)
}

func (g *gateway) updateEnergyDevice(w http.ResponseWriter, r *http.Request) {
	var input platform.EnergyDeviceUpdate
	if decodeEnergy(w, r, &input) {
		_, err := g.energy.UpdateEnergyDevice(r.Context(), &corev1.UpdateEnergyDeviceRequest{
			TenantId: r.PathValue("tenant"), DeviceId: r.PathValue("device"), SiteId: input.SiteID,
			Lifecycle: input.Lifecycle, Secret: input.Secret, Revoke: input.Revoke,
		})
		energyResult(w, nil, err)
	}
}

func (g *gateway) readEnergyAccess(w http.ResponseWriter, r *http.Request) {
	profile, err := g.energy.GetDeviceAccess(r.Context(), energyDeviceRequest(r))
	energyResult(w, accessProfile(profile), err)
}

func (g *gateway) writeEnergyAccess(w http.ResponseWriter, r *http.Request) {
	var input contracts.AccessProfile
	if !decodeEnergy(w, r, &input) {
		return
	}
	_, err := g.energy.SetDeviceAccess(r.Context(), &corev1.SetDeviceAccessRequest{
		TenantId: r.PathValue("tenant"), DeviceId: r.PathValue("device"), Access: accessProfileToPB(input),
	})
	energyResult(w, nil, err)
}

func (g *gateway) readDeviceAccess(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	tenant := r.PathValue("tenant")
	user, secret, ok := r.BasicAuth()
	if !ok || user != tenant {
		energyError(w, status.Error(codes.Unauthenticated, "invalid device credential"))
		return
	}
	profile, err := g.energy.ReadDeviceAccess(r.Context(), &corev1.DeviceEnergyCredentials{
		TenantId: tenant, DeviceId: r.PathValue("device"), Secret: secret,
	})
	energyResult(w, accessProfile(profile), err)
}

func (g *gateway) readShadow(w http.ResponseWriter, r *http.Request) {
	item, err := g.energy.GetEnergyShadow(r.Context(), energyDeviceRequest(r))
	if err != nil {
		energyError(w, err)
		return
	}
	reply(w, shadowView(item))
}

func (g *gateway) writeShadow(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Version  *int64               `json:"version"`
		Settings energyShadowSettings `json:"settings"`
	}
	if !decodeEnergy(w, r, &input) {
		return
	}
	_, err := g.energy.SetDesiredEnergyShadow(r.Context(), &corev1.SetDesiredEnergyShadowRequest{
		TenantId: r.PathValue("tenant"), DeviceId: r.PathValue("device"), Version: input.Version,
		Settings: &corev1.EnergyShadowSettings{ReportIntervalSeconds: input.Settings.ReportIntervalSeconds},
	})
	energyResult(w, nil, err)
}

func (g *gateway) energyHistory(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	from, err := time.Parse(time.RFC3339Nano, q.Get("from"))
	to, endErr := time.Parse(time.RFC3339Nano, q.Get("to"))
	format := q.Get("format")
	clock := q.Get("clock")
	if err != nil || endErr != nil || (format != "" && format != "csv") || (clock != "" && clock != "received") {
		energyInputError(w)
		return
	}
	response, err := g.energy.GetEnergyHistory(r.Context(), &corev1.GetEnergyHistoryRequest{
		TenantId: r.PathValue("tenant"), DeviceId: r.PathValue("device"), Metric: q.Get("metric"),
		From: timestamppb.New(from), To: timestamppb.New(to), Received: clock == "received",
	})
	if err != nil {
		energyError(w, err)
		return
	}
	metric := energyMetric(response.GetMetric())
	points := mapEnergy(response.GetPoints(), energyPoint)
	if format == "csv" {
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="energy-history.csv"`)
		writer := csv.NewWriter(w)
		_ = writer.Write([]string{"timestamp_utc", "metric", "unit", "average", "samples"})
		for _, p := range points {
			_ = writer.Write([]string{p.At.Format(time.RFC3339Nano), metric.Key, metric.Unit, strconv.FormatFloat(p.Value, 'f', -1, 64), strconv.Itoa(p.Count)})
		}
		writer.Flush()
		return
	}
	reply(w, map[string]any{"metric": metric, "points": points})
}

func (g *gateway) energySites(w http.ResponseWriter, r *http.Request) {
	response, err := g.energy.ListEnergySites(r.Context(), energyTenant(r))
	energyResult(w, mapEnergy(response.GetSites(), energySite), err)
}

func (g *gateway) energyRules(w http.ResponseWriter, r *http.Request) {
	response, err := g.energy.ListEnergyRules(r.Context(), energyTenant(r))
	energyResult(w, mapEnergy(response.GetRules(), energyRule), err)
}

func (g *gateway) addEnergyRule(w http.ResponseWriter, r *http.Request) {
	var rule platform.EnergyRule
	if decodeEnergy(w, r, &rule) {
		_, err := g.energy.CreateEnergyRule(r.Context(), &corev1.CreateEnergyRuleRequest{
			TenantId: r.PathValue("tenant"),
			Rule: &corev1.EnergyRule{
				ProductId: rule.ProductID, Metric: rule.Metric, Threshold: rule.Threshold,
				Direction: rule.Direction, DurationSeconds: int64(rule.DurationSec),
			},
		})
		energyResult(w, nil, err)
	}
}

func (g *gateway) energyAlarms(w http.ResponseWriter, r *http.Request) {
	before := int64(0)
	if raw := r.URL.Query().Get("before"); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || value < 1 {
			energyInputError(w)
			return
		}
		before = value
	}
	response, err := g.energy.ListEnergyAlarms(r.Context(), &corev1.ListEnergyAlarmsRequest{TenantId: r.PathValue("tenant"), BeforeId: before})
	energyResult(w, map[string]any{"items": mapEnergy(response.GetAlarms(), energyAlarm), "next": response.GetNextId()}, err)
}

func (g *gateway) confirmEnergyAlarm(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("alarm"), 10, 64)
	if err != nil || id <= 0 {
		energyInputError(w)
		return
	}
	var input struct {
		Note string `json:"note"`
	}
	if decodeEnergy(w, r, &input) {
		_, err := g.energy.ConfirmEnergyAlarm(r.Context(), &corev1.ConfirmEnergyAlarmRequest{
			TenantId: r.PathValue("tenant"), Id: id, Actor: current(r).name, Note: input.Note,
		})
		energyResult(w, nil, err)
	}
}

func (g *gateway) analyzeEnergyAlarm(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("alarm"), 10, 64)
	if err != nil || id <= 0 {
		energyInputError(w)
		return
	}
	if len(g.AlertToken) < 32 || g.agent == "" {
		http.Error(w, "尚未配置运维 Agent 的控制台凭据", http.StatusServiceUnavailable)
		return
	}
	var input struct {
		Question string `json:"question"`
	}
	if !decodeEnergy(w, r, &input) {
		return
	}
	if len(input.Question) > 1200 {
		energyInputError(w)
		return
	}
	tenant := r.PathValue("tenant")
	record, err := g.energy.GetEnergyAlarm(r.Context(), &corev1.EnergyAlarmRequest{TenantId: tenant, Id: id})
	if err != nil {
		energyError(w, err)
		return
	}
	alarm := energyAlarm(record)
	// Send numeric evidence for this alarm, never full device payloads or operator notes.
	alarm.Note, alarm.ConfirmedBy = "", ""
	var points []platform.EnergyPoint
	if alarm.Rule.Metric != "offline" {
		response, err := g.energy.GetEnergyHistory(r.Context(), &corev1.GetEnergyHistoryRequest{
			TenantId: tenant, DeviceId: alarm.DeviceID, Metric: alarm.Rule.Metric, Received: true,
			From: timestamppb.New(alarm.Opened.Add(-15 * time.Minute)), To: timestamppb.New(alarm.Opened.Add(15 * time.Minute)),
		})
		if err != nil {
			energyError(w, err)
			return
		}
		points = mapEnergy(response.GetPoints(), energyPoint)
	}
	body, _ := json.Marshal(map[string]any{"question": strings.TrimSpace(input.Question), "alarm": alarm, "measurements": points})
	request, err := http.NewRequestWithContext(r.Context(), http.MethodPost, g.agent+"/api/v1/energy/analyses", bytes.NewReader(body))
	if err != nil {
		energyError(w, err)
		return
	}
	request.Header.Set("Authorization", "Bearer "+g.AlertToken)
	request.Header.Set("Content-Type", "application/json")
	g.forwardAgent(w, request)
}

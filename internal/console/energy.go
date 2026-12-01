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

	"iot/internal/contracts"
	"iot/internal/platform"
)

const energyPrefix = "/console/api/tenants/{tenant}/energy"

func (g *gateway) registerEnergy() {
	read := func(_ Grant) bool { return true }
	manage := func(grant Grant) bool { return grant.RegisterDevices }
	write := func(grant Grant) bool { return grant.Write }
	diagnose := func(grant Grant) bool { return grant.Diagnose }

	g.energyRoute("GET", "/models", "", read, func(w http.ResponseWriter, _ *http.Request) { reply(w, platform.EnergyModels()) })
	g.energyRoute("GET", "/devices", "", read, g.energyDevices)
	g.energyRoute("POST", "/devices/import", "energy.import", manage, g.importEnergyDevices)
	g.energyRoute("PATCH", "/devices/{device}", "energy.device.update", manage, g.updateEnergyDevice)
	g.energyRoute("GET", "/devices/{device}/shadow", "", read, g.readShadow)
	g.energyRoute("PUT", "/devices/{device}/shadow", "energy.shadow.update", write, g.writeShadow)
	g.energyRoute("GET", "/devices/{device}/history", "", read, g.energyHistory)
	g.energyRoute("GET", "/sites", "", read, g.energySites)
	g.energyRoute("GET", "/rules", "", read, g.energyRules)
	g.energyRoute("POST", "/rules", "energy.rule.create", write, g.addEnergyRule)
	g.energyRoute("GET", "/alarms", "", read, g.energyAlarms)
	g.energyRoute("POST", "/alarms/{alarm}/confirmation", "energy.alarm.confirm", write, g.confirmEnergyAlarm)
	g.energyRoute("POST", "/alarms/{alarm}/analysis", "energy.alarm.analysis", diagnose, g.analyzeEnergyAlarm)
	base := "/device-api/v1/tenants/{tenant}/devices/{device}/shadow"
	g.deviceMux.HandleFunc("GET "+base, g.deviceShadow(g.readShadow))
	g.deviceMux.HandleFunc("PUT "+base, g.deviceShadow(func(w http.ResponseWriter, r *http.Request) { g.saveShadow(w, r, true) }))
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

func energyError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, platform.ErrEnergyInput):
		http.Error(w, "参数不符合能源模型或操作范围", http.StatusBadRequest)
	case errors.Is(err, platform.ErrNotFound):
		http.Error(w, "设备或告警不存在", http.StatusNotFound)
	case errors.Is(err, platform.ErrAlreadyExists), errors.Is(err, platform.ErrEnergyVersion):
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
		energyError(w, platform.ErrEnergyInput)
		return false
	}
	return true
}

func (g *gateway) energyDevices(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	site, product, after := query.Get("site"), query.Get("product"), query.Get("after")
	for _, v := range []string{site, product, after} {
		if !platform.ValidEnergyFilter(v) {
			energyError(w, platform.ErrEnergyInput)
			return
		}
	}
	items, err := g.energy.EnergyDevices(r.Context(), r.PathValue("tenant"), site, product, after)
	next := ""
	if len(items) > 100 {
		items = items[:100]
		next = items[99].DeviceID
	}
	energyResult(w, map[string]any{"items": items, "next": next}, err)
}

func (g *gateway) importEnergyDevices(w http.ResponseWriter, r *http.Request) {
	reader := csv.NewReader(http.MaxBytesReader(w, r.Body, 16<<10))
	reader.FieldsPerRecord = 4
	columns, err := reader.Read()
	if err != nil || strings.Join(columns, ",") != "deviceId,productId,siteId,secret" {
		energyError(w, platform.ErrEnergyInput)
		return
	}
	items := []platform.EnergyRegistration{}
	for {
		row, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || len(items) == 20 {
			energyError(w, platform.ErrEnergyInput)
			return
		}
		items = append(items, platform.EnergyRegistration{DeviceID: row[0], ProductID: row[1], SiteID: row[2], Secret: row[3]})
	}
	energyResult(w, nil, g.energy.ImportEnergyDevices(r.Context(), r.PathValue("tenant"), items))
}

func (g *gateway) updateEnergyDevice(w http.ResponseWriter, r *http.Request) {
	var input platform.EnergyDeviceUpdate
	if decodeEnergy(w, r, &input) {
		energyResult(w, nil, g.energy.UpdateEnergyDevice(r.Context(), r.PathValue("tenant"), r.PathValue("device"), input))
	}
}

func (g *gateway) deviceShadow(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		tenant, device := r.PathValue("tenant"), r.PathValue("device")
		user, password, ok := r.BasicAuth()
		if !ok || user != tenant || !g.energy.AuthenticateDeviceContext(r.Context(), tenant, device, password) {
			w.Header().Set("WWW-Authenticate", `Basic realm="iot-device"`)
			http.Error(w, "设备凭据无效", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

func (g *gateway) readShadow(w http.ResponseWriter, r *http.Request) {
	item, err := g.energy.EnergyShadow(r.Context(), r.PathValue("tenant"), r.PathValue("device"))
	energyResult(w, item, err)
}

func (g *gateway) writeShadow(w http.ResponseWriter, r *http.Request) { g.saveShadow(w, r, false) }

func (g *gateway) saveShadow(w http.ResponseWriter, r *http.Request, reported bool) {
	var input struct {
		Version  *int64                  `json:"version"`
		Settings platform.ShadowSettings `json:"settings"`
	}
	if !decodeEnergy(w, r, &input) {
		return
	}
	if input.Version == nil {
		energyError(w, platform.ErrEnergyInput)
		return
	}
	energyResult(w, nil, g.energy.SaveEnergyShadow(r.Context(), r.PathValue("tenant"), r.PathValue("device"), *input.Version, input.Settings, reported))
}

func (g *gateway) energyHistory(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	from, err := time.Parse(time.RFC3339Nano, q.Get("from"))
	to, endErr := time.Parse(time.RFC3339Nano, q.Get("to"))
	format := q.Get("format")
	clock := q.Get("clock")
	if err != nil || endErr != nil || (format != "" && format != "csv") || (clock != "" && clock != "received") {
		energyError(w, platform.ErrEnergyInput)
		return
	}
	points, metric, err := g.energy.EnergyHistory(r.Context(), r.PathValue("tenant"), r.PathValue("device"), q.Get("metric"), from, to, clock == "received")
	if err != nil {
		energyError(w, err)
		return
	}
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
	items, err := g.energy.EnergySites(r.Context(), r.PathValue("tenant"))
	energyResult(w, items, err)
}
func (g *gateway) energyRules(w http.ResponseWriter, r *http.Request) {
	items, err := g.energy.EnergyRules(r.Context(), r.PathValue("tenant"))
	energyResult(w, items, err)
}
func (g *gateway) addEnergyRule(w http.ResponseWriter, r *http.Request) {
	var item platform.EnergyRule
	if decodeEnergy(w, r, &item) {
		energyResult(w, nil, g.energy.SaveEnergyRule(r.Context(), r.PathValue("tenant"), item))
	}
}
func (g *gateway) energyAlarms(w http.ResponseWriter, r *http.Request) {
	before := int64(0)
	if raw := r.URL.Query().Get("before"); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || value < 1 {
			energyError(w, platform.ErrEnergyInput)
			return
		}
		before = value
	}
	items, err := g.energy.EnergyAlarms(r.Context(), r.PathValue("tenant"), 0, before)
	next := int64(0)
	if len(items) > 50 {
		items = items[:50]
		next = items[49].ID
	}
	energyResult(w, map[string]any{"items": items, "next": next}, err)
}

func (g *gateway) confirmEnergyAlarm(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("alarm"), 10, 64)
	if err != nil || id <= 0 {
		energyError(w, platform.ErrEnergyInput)
		return
	}
	var input struct {
		Note string `json:"note"`
	}
	if decodeEnergy(w, r, &input) {
		energyResult(w, nil, g.energy.ConfirmEnergyAlarm(r.Context(), r.PathValue("tenant"), id, current(r).name, strings.TrimSpace(input.Note)))
	}
}

func (g *gateway) analyzeEnergyAlarm(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("alarm"), 10, 64)
	if err != nil || id <= 0 {
		energyError(w, platform.ErrEnergyInput)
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
		energyError(w, platform.ErrEnergyInput)
		return
	}
	tenant := r.PathValue("tenant")
	items, err := g.energy.EnergyAlarms(r.Context(), tenant, id, 0)
	if err != nil {
		energyError(w, err)
		return
	}
	if len(items) == 0 {
		energyError(w, platform.ErrNotFound)
		return
	}
	alarm := items[0]
	// Send numeric evidence for this alarm, never full device payloads or operator notes.
	alarm.Note, alarm.ConfirmedBy = "", ""
	var points []platform.EnergyPoint
	if alarm.Rule.Metric != "offline" {
		points, _, err = g.energy.EnergyHistory(r.Context(), tenant, alarm.DeviceID, alarm.Rule.Metric, alarm.Opened.Add(-15*time.Minute), alarm.Opened.Add(15*time.Minute), true)
		if err != nil {
			energyError(w, err)
			return
		}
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

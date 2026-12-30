package console

import (
	"context"
	"crypto/hmac"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"iot/internal/contracts"
	"iot/internal/managementroute"
	"iot/internal/managementwire"
	corev1 "iot/proto/core/v1"
)

func alertAccess(w http.ResponseWriter, r *http.Request) bool {
	actor := current(r)
	if _, ok := actor.Tenants[r.PathValue("tenant")]; !ok || !actor.PlatformAlerts {
		http.Error(w, "需要平台告警权限和当前租户访问权限", 403)
		return false
	}
	return true
}

type alertDraft struct {
	Answer   string               `json:"answer"`
	Observed bool                 `json:"observed,omitempty"`
	Tool     *contracts.AlertTool `json:"tool,omitempty"`
}

func (g *gateway) askAlert(ctx context.Context, lang, id string, body io.Reader) (alertDraft, int, error) {
	var draft alertDraft
	if _, err := hex.DecodeString(id); err != nil || len(id) != 64 {
		return draft, 400, errors.New("告警标识无效")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, g.agent+"/api/v1/alerts/"+id+"/messages", body)
	if err != nil {
		return draft, 400, errors.New("请求无效")
	}
	request.Header.Set("Authorization", "Bearer "+g.AlertToken)
	request.Header.Set("Accept-Language", lang)
	request.Header.Set("Content-Type", "application/json")
	response, err := g.callAgent(request)
	if err != nil {
		return draft, 502, err
	}
	defer response.Body.Close()
	reply := io.LimitReader(response.Body, 2<<20)
	if response.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(reply)
		return draft, response.StatusCode, errors.New(strings.TrimSpace(string(raw)))
	}
	if err := contracts.DecodeRequestJSON(reply, &draft); err != nil || (draft.Tool == nil) == (draft.Answer == "") {
		return draft, 502, errors.New("助手回复格式无效")
	}
	return draft, http.StatusOK, nil
}

func (g *gateway) alertConversation(w http.ResponseWriter, r *http.Request) {
	draft, code, err := g.askAlert(r.Context(), consoleLanguage(r), r.PathValue("id"), http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		http.Error(w, err.Error(), code)
		return
	}
	if draft.Tool == nil {
		reply(w, draft)
		return
	}
	tool := *draft.Tool
	if !tool.Valid() {
		invalidTenantRequest(w)
		return
	}
	tenant := r.PathValue("tenant")
	switch tool.Name {
	case contracts.ReadAlertLogs, contracts.ReadDeadLetters:
		g.inspectAlert(w, r, tool.Name)
		return
	case contracts.ReadDeviceCommands:
		if !requirePermission(w, r, "device:view") {
			return
		}
		g.listDeviceCommands(w, r, tool.Target)
		return
	case contracts.ProposeDeviceCommand:
		g.previewDeviceCommand(w, r, tool)
		return
	}
	if tool.Name == contracts.ReadCommandStatus {
		if !requirePermission(w, r, "command:view") {
			return
		}
		if g.core == nil {
			http.Error(w, "命令服务暂不可用", 503)
			return
		}
		cmd, err := managementwire.GetCommand(r.Context(), g.core, managementroute.ManagementParameters{TenantID: tenant, CommandID: tool.Target})
		if err != nil {
			tenantRPCError(w, err)
			return
		}
		if cmd.ID != tool.Target || cmd.TenantID != tenant {
			http.Error(w, "命令查询结果无效", 502)
			return
		}
		reply(w, map[string]any{"observed": true, "answer": fmt.Sprintf(localized(r, "租户 %s · 设备 %s · 命令 %s\n状态：%s", "Tenant %s · Device %s · Command %s\nStatus: %s"), tenant, cmd.DeviceID, cmd.ID, cmd.Status)})
		return
	}
	if tool.Name == contracts.ReadDeviceShadow && !requirePermission(w, r, "fleet:view") {
		return
	}
	if tool.Name != contracts.ReadDeviceShadow && tool.Name != contracts.ProposeInterval {
		invalidTenantRequest(w)
		return
	}
	if g.fleet == nil {
		http.Error(w, "设备工作台暂不可用", 503)
		return
	}
	if tool.Name == contracts.ProposeInterval && !requirePermission(w, r, "shadow:update") {
		return
	}
	device := &corev1.FleetDeviceRequest{TenantId: tenant, DeviceId: tool.Target}
	shadow, err := g.fleet.GetFleetShadow(r.Context(), device)
	if err != nil {
		tenantRPCError(w, err)
		return
	}
	state := shadowView(shadow)
	text := fmt.Sprintf(localized(r, "租户 %s · 设备 %s\n当前期望周期：%s；设备已上报周期：%s。", "Tenant %s · Device %s\nDesired interval: %s. Reported: %s. "), tenant, tool.Target, intervalText(r, state.Desired), intervalText(r, state.Reported))
	if tool.Name == contracts.ReadDeviceShadow || (state.Desired.ReportIntervalSeconds != nil && *state.Desired.ReportIntervalSeconds == tool.Seconds) {
		reply(w, map[string]any{"answer": text + syncText(r, state), "observed": true})
		return
	}
	profile, err := g.access.GetDeviceAccess(r.Context(), &corev1.GetDeviceRequest{TenantId: tenant, DeviceId: tool.Target})
	if err != nil {
		tenantRPCError(w, err)
		return
	}
	info, err := g.fleet.GetFleetDevice(r.Context(), device)
	if err != nil {
		tenantRPCError(w, err)
		return
	}
	if profile.GetProtocol() != contracts.ProtocolMQTT || info.GetLifecycle() != "active" || info.GetRevoked() {
		http.Error(w, "仅启用且凭据有效的 MQTT 设备支持采样周期下发", 409)
		return
	}
	action := newAlertAction(r, contracts.ProposeInterval)
	action.Device = tool.Target
	action.Version = state.Version
	action.Seconds = tool.Seconds
	g.replyPreview(w, r, action, "interval", localized(r, "修改前：", "Before: ")+text, "")
}

func (g *gateway) replyPreview(w http.ResponseWriter, r *http.Request, a alertAction, kind, answer, detail string) {
	preview := map[string]any{
		"kind": kind, "operationId": a.ID, "tenant": a.Tenant, "device": a.Device,
		"expires": a.Expires, "token": g.signAlertAction(a, current(r)),
	}
	if detail != "" {
		preview["detail"] = detail
	}
	if kind == "interval" {
		preview["seconds"] = a.Seconds
	}
	reply(w, map[string]any{"answer": answer, "preview": preview})
}

func (g *gateway) signAlertAction(action alertAction, actor person) string {
	data, _ := json.Marshal(action)
	claim := base64.RawURLEncoding.EncodeToString(data)
	return claim + "." + g.mac("alert-confirmation:"+claim, actor.account)
}

func intervalText(r *http.Request, settings contracts.ShadowSettings) string {
	if settings.ReportIntervalSeconds == nil {
		return localized(r, "未设置", "Not set")
	}
	return fmt.Sprintf(localized(r, "%d 秒", "%d s"), *settings.ReportIntervalSeconds)
}

func syncText(r *http.Request, s contracts.DeviceShadow) string {
	if s.InSync {
		return localized(r, "设备已同步。", "In sync.")
	}
	if s.Version == 0 {
		return localized(r, "尚无期望配置。", "No desired configuration.")
	}
	return localized(r, "等待设备同步。", "Waiting for device.")
}

// A signed preview binds the operator, tenant, event and exact operation inputs.
type alertAction struct {
	Kind                             string
	Product                          string
	Command                          string
	Parameters                       map[string]json.RawMessage
	Record                           *letterRef
	ID, Actor, Tenant, Alert, Device string
	Version, Seconds, Expires        int64
}

func (g *gateway) confirmAlertAction(w http.ResponseWriter, r *http.Request) {
	if !alertAccess(w, r) {
		return
	}
	actor := current(r)
	tenant := r.PathValue("tenant")
	if !extendAgentDeadline(w) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), agentRequestTimeout)
	defer cancel()
	r = r.WithContext(ctx)
	var input struct {
		Token string `json:"token"`
	}
	if !decodeTenantRequest(w, r, &input) {
		return
	}
	claim, sig, ok := strings.Cut(input.Token, ".")
	if !ok || !hmac.Equal([]byte(sig), []byte(g.mac("alert-confirmation:"+claim, actor.account))) {
		http.Error(w, "操作确认无效", 403)
		return
	}
	data, err := base64.RawURLEncoding.DecodeString(claim)
	var a alertAction
	if err != nil || json.Unmarshal(data, &a) != nil || a.Actor != actor.name || a.Tenant != tenant || a.Alert != r.PathValue("id") {
		http.Error(w, "操作确认与当前会话不符", 403)
		return
	}
	if time.Now().Unix() >= a.Expires {
		http.Error(w, "确认已过期，请重新提出修改", 410)
		return
	}
	required := map[string]string{contracts.ProposeDeviceCommand: "command:send", "replay": "dlq:replay", contracts.ProposeInterval: "shadow:update"}
	if !requirePermission(w, r, required[a.Kind]) {
		return
	}
	if a.Kind == contracts.ProposeDeviceCommand {
		g.confirmDeviceCommand(w, r, a)
		return
	}
	if a.Kind == "replay" {
		r.SetPathValue("device", a.Device)
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { g.confirmReplay(w, r, a) })
		handler = g.audited(auditRule{action: "alert.dlq.replay", path: "device"}, handler)
		handler(w, r)
		return
	}
	if a.Kind != contracts.ProposeInterval {
		invalidTenantRequest(w)
		return
	}
	if g.fleet == nil {
		http.Error(w, "设备工作台暂不可用", 503)
		return
	}
	r.SetPathValue("device", a.Device)
	execute := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := g.fleet.SetDesiredFleetShadow(r.Context(), &corev1.SetDesiredFleetShadowRequest{TenantId: tenant, DeviceId: a.Device, Version: &a.Version, Settings: &corev1.FleetShadowSettings{ReportIntervalSeconds: &a.Seconds}})
		if err != nil {
			tenantRPCError(w, err)
			return
		}
		reply(w, map[string]any{"operationId": a.ID, "version": a.Version + 1})
	})
	execute = g.audited(auditRule{action: "alert.shadow.confirm", path: "device"}, execute)
	log.Printf("console alert confirmation user=%q tenant=%q device=%q event=%q operation=%q", actor.name, tenant, a.Device, a.Alert, a.ID)
	execute(w, r)
}

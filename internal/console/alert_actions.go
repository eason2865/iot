package console

import (
	"crypto/hmac"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"iot/internal/contracts"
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

func (g *gateway) alertConversation(w http.ResponseWriter, r *http.Request) {
	response := httptest.NewRecorder()
	g.platformOps(response, r)
	if response.Code != http.StatusOK {
		http.Error(w, strings.TrimSpace(response.Body.String()), response.Code)
		return
	}
	var draft struct {
		Answer   string               `json:"answer"`
		Observed bool                 `json:"observed,omitempty"`
		Tool     *contracts.AlertTool `json:"tool,omitempty"`
	}
	if err := contracts.DecodeRequestJSON(response.Body, &draft); err != nil || (draft.Tool == nil) == (draft.Answer == "") {
		http.Error(w, "助手回复格式无效", 502)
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
	if tool.Name == contracts.ReadCommandStatus {
		if g.core == nil {
			http.Error(w, "命令服务暂不可用", 503)
			return
		}
		res, err := g.core.GetCommand(r.Context(), &corev1.GetCommandRequest{TenantId: tenant, Id: tool.Target})
		if err != nil {
			tenantRPCError(w, err)
			return
		}
		cmd := res.GetCommand()
		if cmd.GetId() != tool.Target || cmd.GetTenantId() != tenant {
			http.Error(w, "命令查询结果无效", 502)
			return
		}
		reply(w, map[string]any{"observed": true, "answer": fmt.Sprintf("租户 %s · 设备 %s · 命令 %s\n状态：%s", tenant, cmd.GetDeviceId(), cmd.GetId(), cmd.GetStatus())})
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
	if tool.Name == contracts.ProposeInterval && !current(r).Tenants[tenant].Write {
		http.Error(w, "没有此租户的写权限", 403)
		return
	}
	device := &corev1.FleetDeviceRequest{TenantId: tenant, DeviceId: tool.Target}
	shadow, err := g.fleet.GetFleetShadow(r.Context(), device)
	if err != nil {
		tenantRPCError(w, err)
		return
	}
	state := shadowView(shadow)
	text := fmt.Sprintf("租户 %s · 设备 %s\n当前期望周期：%s；设备已上报周期：%s。", tenant, tool.Target, intervalText(state.Desired), intervalText(state.Reported))
	if tool.Name == contracts.ReadDeviceShadow || (state.Desired.ReportIntervalSeconds != nil && *state.Desired.ReportIntervalSeconds == tool.Seconds) {
		reply(w, map[string]any{"answer": text + syncText(state), "observed": true})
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
	action := intervalAction{ID: rand.Text(), Actor: current(r).name, Tenant: tenant, Alert: r.PathValue("id"), Device: tool.Target, Version: state.Version, Seconds: tool.Seconds, Expires: time.Now().Add(5 * time.Minute).Unix()}
	token := g.signIntervalAction(action, current(r))
	reply(w, map[string]any{"answer": "修改前：" + text, "preview": map[string]any{"token": token, "tenant": tenant, "device": tool.Target, "seconds": tool.Seconds, "expires": action.Expires, "operationId": action.ID}})
}

func (g *gateway) signIntervalAction(action intervalAction, actor person) string {
	data, _ := json.Marshal(action)
	claim := base64.RawURLEncoding.EncodeToString(data)
	return claim + "." + g.mac("sampling-confirmation:"+claim, actor.account)
}

func intervalText(settings contracts.ShadowSettings) string {
	if settings.ReportIntervalSeconds == nil {
		return "未设置"
	}
	return fmt.Sprintf("%d 秒", *settings.ReportIntervalSeconds)
}
func syncText(s contracts.DeviceShadow) string {
	if s.InSync {
		return "设备已同步。"
	}
	if s.Version == 0 {
		return "尚无期望配置。"
	}
	return "等待设备同步。"
}

// The signed snapshot binds the confirmation to one user, event and shadow version.
// The Core's atomic version check fences duplicate clicks across gateway replicas.
type intervalAction struct {
	ID, Actor, Tenant, Alert, Device string
	Version, Seconds, Expires        int64
}

func (g *gateway) confirmAlertAction(w http.ResponseWriter, r *http.Request) {
	if !alertAccess(w, r) {
		return
	}
	actor := current(r)
	tenant := r.PathValue("tenant")
	if !actor.Tenants[tenant].Write {
		http.Error(w, "没有此租户的写权限", 403)
		return
	}
	var input struct {
		Token string `json:"token"`
	}
	if !decodeTenantRequest(w, r, &input) {
		return
	}
	claim, sig, ok := strings.Cut(input.Token, ".")
	if !ok || !hmac.Equal([]byte(sig), []byte(g.mac("sampling-confirmation:"+claim, actor.account))) {
		http.Error(w, "操作确认无效", 403)
		return
	}
	data, err := base64.RawURLEncoding.DecodeString(claim)
	var a intervalAction
	if err != nil || json.Unmarshal(data, &a) != nil || a.Actor != actor.name || a.Tenant != tenant || a.Alert != r.PathValue("id") {
		http.Error(w, "操作确认与当前会话不符", 403)
		return
	}
	if time.Now().Unix() >= a.Expires {
		http.Error(w, "确认已过期，请重新提出修改", 410)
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
	if g.db != nil {
		execute = g.audited("alert.shadow.confirm", execute)
	}
	log.Printf("console alert confirmation user=%q tenant=%q device=%q event=%q operation=%q", actor.name, tenant, a.Device, a.Alert, a.ID)
	execute(w, r)
}

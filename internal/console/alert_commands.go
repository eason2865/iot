package console

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"iot/internal/contracts"
	"iot/internal/fleetwire"
	"iot/internal/productmodel"
	pb "iot/proto/core/v1"
	"log"
	"net/http"
	"time"
)

func newAlertAction(r *http.Request, kind string) alertAction {
	return alertAction{ID: rand.Text(), Actor: current(r).name, Tenant: r.PathValue("tenant"), Alert: r.PathValue("id"), Kind: kind, Expires: time.Now().Add(5 * time.Minute).Unix()}
}

func (g *gateway) deviceCommandModel(w http.ResponseWriter, r *http.Request, a *alertAction) (*productmodel.Model, bool) {
	if g.core == nil || g.fleet == nil || g.access == nil {
		http.Error(w, "设备服务暂不可用", 503)
		return nil, false
	}
	d, err := g.fleet.GetFleetDevice(r.Context(), &pb.FleetDeviceRequest{TenantId: a.Tenant, DeviceId: a.Device})
	if err != nil {
		tenantRPCError(w, err)
		return nil, false
	}
	profile, err := g.access.GetDeviceAccess(r.Context(), &pb.GetDeviceRequest{TenantId: a.Tenant, DeviceId: a.Device})
	if err != nil {
		tenantRPCError(w, err)
		return nil, false
	}
	if d.GetRevoked() || d.GetLifecycle() != "active" || profile.GetProtocol() != contracts.ProtocolMQTT {
		http.Error(w, "此设备当前不能接收 MQTT 指令", 409)
		return nil, false
	}
	if a.Product != "" && (a.Product != d.GetProductId() || a.Version != int64(d.GetModelVersion())) {
		http.Error(w, "设备绑定的物模型已变更", 409)
		return nil, false
	}
	a.Product = d.GetProductId()
	a.Version = int64(d.GetModelVersion())
	models, err := g.fleet.ListFleetModels(r.Context(), fleetTenant(r))
	if err != nil {
		tenantRPCError(w, err)
		return nil, false
	}
	for _, m := range models.GetModels() {
		if m.GetId() != a.Product || int64(m.GetVersion()) != a.Version {
			continue
		}
		model := fleetwire.Decode(m)
		return &model, true
	}
	http.Error(w, "设备未绑定可用的物模型版本", 422)
	return nil, false
}
func (g *gateway) listDeviceCommands(w http.ResponseWriter, r *http.Request, device string) {
	a := newAlertAction(r, contracts.ReadDeviceCommands)
	a.Device = device
	model, ok := g.deviceCommandModel(w, r, &a)
	if !ok {
		return
	}
	if len(model.Commands) == 0 {
		reply(w, map[string]any{"observed": true, "answer": "该设备绑定的物模型尚未声明指令。"})
		return
	}
	defs, _ := json.Marshal(model.Commands)
	reply(w, map[string]any{"observed": true, "answer": fmt.Sprintf("设备 %s · %s v%d 支持的指令及参数：\n%s", a.Device, a.Product, a.Version, defs)})
}
func (g *gateway) commandPayload(w http.ResponseWriter, r *http.Request, a *alertAction) ([]byte, bool) {
	model, ok := g.deviceCommandModel(w, r, a)
	if !ok {
		return nil, false
	}
	for _, c := range model.Commands {
		if c.Name != a.Command {
			continue
		}
		payload, err := c.Payload(a.Parameters)
		if err != nil {
			http.Error(w, "参数与此设备物模型的指令定义不符", 422)
			return nil, false
		}
		return payload, true
	}
	http.Error(w, "设备绑定的物模型未声明此指令", 422)
	return nil, false
}

func (g *gateway) previewDeviceCommand(w http.ResponseWriter, r *http.Request, t contracts.AlertTool) {
	if !current(r).Tenants[r.PathValue("tenant")].Write {
		http.Error(w, "没有此租户的写权限", 403)
		return
	}
	a := newAlertAction(r, t.Name)
	a.Device = t.Target
	a.Command = t.Command
	a.Parameters = t.Parameters
	payload, ok := g.commandPayload(w, r, &a)
	if !ok {
		return
	}
	g.replyPreview(w, r, a, "command", "请核对即将发送到设备的指令和参数。", string(payload))
}

func (g *gateway) confirmDeviceCommand(w http.ResponseWriter, r *http.Request, a alertAction) {
	payload, ok := g.commandPayload(w, r, &a)
	if !ok {
		return
	}
	r.SetPathValue("device", a.Device)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		res, err := g.core.CreateCommand(r.Context(), &pb.CreateCommandRequest{TenantId: a.Tenant, DeviceId: a.Device, IdempotencyKey: a.ID, Payload: payload})
		if err != nil {
			tenantRPCError(w, err)
			return
		}
		log.Printf("console confirmed device command user=%q tenant=%q device=%q event=%q command=%q", a.Actor, a.Tenant, a.Device, a.Alert, res.GetCommand().GetId())
		reply(w, map[string]any{"id": res.GetCommand().GetId(), "status": res.GetCommand().GetStatus()})
	})
	if g.db != nil {
		handler = g.audited("command.create", handler)
	}
	handler(w, r)
}

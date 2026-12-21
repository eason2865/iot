package console

import (
	"log"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"iot/internal/contracts"
	"iot/internal/managementwire"
	pb "iot/proto/core/v1"
)

func (g *gateway) submitCommand(r *http.Request, key string, req managementwire.CommandRequest) (contracts.CommandResponse, error) {
	if g.core == nil {
		return contracts.CommandResponse{}, status.Error(codes.Unavailable, "device service unavailable")
	}
	tenant, device := r.PathValue("tenant"), r.PathValue("device")
	cmd, err := managementwire.SubmitCommand(r.Context(), g.core, tenant, device, key, req)
	if err == nil {
		if scope, ok := r.Context().Value(auditKey{}).(*auditScope); ok {
			scope.command = cmd.ID
		}
		log.Printf("console command user=%q tenant=%q device=%q event=%q command=%q", current(r).name, tenant, device, r.PathValue("id"), cmd.ID)
	}
	return cmd, err
}

func commandRequestKey(w http.ResponseWriter, r *http.Request) string {
	if !current(r).Tenants[r.PathValue("tenant")].Write {
		http.Error(w, "没有此操作权限", http.StatusForbidden)
		return ""
	}
	device := r.PathValue("device")
	if contracts.ValidateDeviceIdentity(r.PathValue("tenant"), device) != nil || r.URL.RawQuery != "" {
		invalidTenantRequest(w)
		return ""
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || keys[0] == "" || contracts.ValidateIdempotencyKey(keys[0]) != nil {
		http.Error(w, "需要一个命令请求标识", 400)
		return ""
	}
	return keys[0]
}

func (g *gateway) lookupCommandRequest(w http.ResponseWriter, r *http.Request) {
	key := commandRequestKey(w, r)
	if key == "" {
		return
	}
	if g.core == nil {
		http.Error(w, "设备服务暂不可用", http.StatusServiceUnavailable)
		return
	}
	res, err := g.core.GetCommand(r.Context(), &pb.GetCommandRequest{TenantId: r.PathValue("tenant"), DeviceId: r.PathValue("device"), IdempotencyKey: key})
	tenantResult(w, map[string]string{"id": res.GetCommand().GetId()}, err)
}

func (g *gateway) createDeviceCommand(w http.ResponseWriter, r *http.Request) {
	key := commandRequestKey(w, r)
	if key == "" {
		return
	}
	var req managementwire.CommandRequest
	if err := contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, 1<<20), &req); err != nil {
		invalidTenantRequest(w)
		return
	}
	cmd, err := g.submitCommand(r, key, req)
	managementwire.WriteResult(w, http.StatusCreated, cmd, err)
}

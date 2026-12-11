package console

import (
	"encoding/json"
	"log"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"iot/internal/contracts"
	"iot/internal/managementwire"
)

func (g *gateway) submitCommand(r *http.Request, key string, payload json.RawMessage) (contracts.CommandResponse, error) {
	if g.core == nil {
		return contracts.CommandResponse{}, status.Error(codes.Unavailable, "device service unavailable")
	}
	tenant, device := r.PathValue("tenant"), r.PathValue("device")
	cmd, err := managementwire.SubmitCommand(r.Context(), g.core, tenant, device, key, payload)
	if err == nil {
		if scope, ok := r.Context().Value(auditKey{}).(*auditScope); ok {
			scope.command = cmd.ID
		}
		log.Printf("console command user=%q tenant=%q device=%q event=%q command=%q", current(r).name, tenant, device, r.PathValue("id"), cmd.ID)
	}
	return cmd, err
}

func (g *gateway) createDeviceCommand(w http.ResponseWriter, r *http.Request) {
	if !current(r).Tenants[r.PathValue("tenant")].Write {
		http.Error(w, "没有此操作权限", http.StatusForbidden)
		return
	}
	device := r.PathValue("device")
	if contracts.ValidateDeviceIdentity(r.PathValue("tenant"), device) != nil || device == "." || device == ".." || r.URL.RawQuery != "" {
		invalidTenantRequest(w)
		return
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || keys[0] == "" {
		http.Error(w, "需要一个命令请求标识", 400)
		return
	}
	var req struct {
		Payload json.RawMessage `json:"payload"`
	}
	if err := contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, 1<<20), &req); err != nil {
		invalidTenantRequest(w)
		return
	}
	cmd, err := g.submitCommand(r, keys[0], req.Payload)
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(managementwire.HTTPStatus(err))
		_ = json.NewEncoder(w).Encode(map[string]string{"error": status.Convert(err).Message()})
		return
	}
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(cmd)
}

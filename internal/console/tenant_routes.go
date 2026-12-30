package console

import (
	"net/http"
	"strings"
	"time"

	"iot/internal/contracts"
	"iot/internal/managementwire"
)

// Command diagnosis uses a tenant credential. Device alarm analysis uses
// the Agent's console credential without granting platform-wide access.
func (g *gateway) commandDiagnosisAvailable(c credential) bool {
	return g.agent != "" && c.Operator != "" && !strings.ContainsAny(c.Operator, " \t\r\n")
}

func (g *gateway) alertsAvailable() bool {
	return g.agent != "" && len(g.AlertToken) >= 32 && !strings.ContainsAny(g.AlertToken, " \t\r\n")
}

func (g *gateway) supportsGrant(c credential, grant Grant) bool {
	return (!grant.Can("command:diagnose") || g.commandDiagnosisAvailable(c)) &&
		(!grant.Can("alarm:analyze") || g.alertsAvailable())
}

func allow(ids ...string) func(Grant) bool {
	return func(grant Grant) bool {
		for _, id := range ids {
			if grant.Can(id) {
				return true
			}
		}
		return false
	}
}

func requirePermission(w http.ResponseWriter, r *http.Request, id string) bool {
	grant, ok := current(r).Tenants[r.PathValue("tenant")]
	if !ok || !grant.Can(id) {
		http.Error(w, "没有此操作权限", http.StatusForbidden)
		return false
	}
	return true
}

func (g *gateway) tenantRoute(method, path string, audit auditRule, allowed func(Grant) bool, handle http.HandlerFunc, writeTimeout ...time.Duration) {
	// Leave time to persist the audit outcome and write an upstream timeout.
	deadline := managementwire.RPCTimeout + 2*time.Second
	if len(writeTimeout) > 0 {
		deadline = writeTimeout[0]
	}
	handle = g.audited(audit, handle)
	g.mux.HandleFunc(method+" "+path, func(w http.ResponseWriter, r *http.Request) {
		grant, ok := current(r).Tenants[r.PathValue("tenant")]
		if !ok || !allowed(grant) {
			http.Error(w, "没有此操作权限", http.StatusForbidden)
			return
		}
		if !extendWriteDeadline(w, deadline) {
			return
		}
		handle(w, r)
	})
}

func invalidTenantRequest(w http.ResponseWriter) {
	http.Error(w, "请求参数无效", http.StatusBadRequest)
}

func tenantRPCError(w http.ResponseWriter, err error) {
	code := managementwire.HTTPStatus(err)
	switch code {
	case http.StatusBadRequest:
		invalidTenantRequest(w)
	case http.StatusUnauthorized:
		w.Header().Set("WWW-Authenticate", `Basic realm="iot-device"`)
		http.Error(w, "设备凭据无效", code)
	case http.StatusNotFound:
		http.Error(w, "请求的资源不存在", code)
	case http.StatusConflict:
		http.Error(w, "记录已存在或已更新，请刷新后重试", code)
	case http.StatusForbidden:
		http.Error(w, "没有此操作权限", code)
	case http.StatusTooManyRequests:
		http.Error(w, "请求过多，请稍后重试", code)
	default:
		// Console clients retry dependency errors without exposing upstream detail.
		http.Error(w, "服务暂不可用", http.StatusServiceUnavailable)
	}
}

func tenantResult(w http.ResponseWriter, value any, err error) {
	if err != nil {
		tenantRPCError(w, err)
		return
	}
	if value == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	reply(w, value)
}

const tenantRequestLimit = 64 << 10

func decodeTenantRequest(w http.ResponseWriter, r *http.Request, out any) bool {
	if err := contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, tenantRequestLimit), out); err != nil {
		invalidTenantRequest(w)
		return false
	}
	return true
}

func mapItems[From, To any](items []From, convert func(From) To) []To {
	result := make([]To, 0, len(items))
	for _, item := range items {
		result = append(result, convert(item))
	}
	return result
}

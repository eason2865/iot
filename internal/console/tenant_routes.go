package console

import (
	"net/http"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"iot/internal/contracts"
)

func (g *gateway) tenantRoute(method, path, action string, allowed func(Grant) bool, handle http.HandlerFunc, writeTimeout ...time.Duration) {
	if action != "" && g.db != nil {
		handle = g.audited(action, handle)
	}
	g.mux.HandleFunc(method+" "+path, func(w http.ResponseWriter, r *http.Request) {
		grant, ok := current(r).Tenants[r.PathValue("tenant")]
		if !ok || !allowed(grant) {
			http.Error(w, "没有此操作权限", http.StatusForbidden)
			return
		}
		if len(writeTimeout) > 0 && !extendWriteDeadline(w, writeTimeout[0]) {
			return
		}
		handle(w, r)
	})
}

func invalidTenantRequest(w http.ResponseWriter) {
	http.Error(w, "请求参数无效", http.StatusBadRequest)
}

func tenantRPCError(w http.ResponseWriter, err error) {
	switch status.Code(err) {
	case codes.InvalidArgument:
		invalidTenantRequest(w)
	case codes.Unauthenticated:
		w.Header().Set("WWW-Authenticate", `Basic realm="iot-device"`)
		http.Error(w, "设备凭据无效", http.StatusUnauthorized)
	case codes.NotFound:
		http.Error(w, "设备或告警不存在", http.StatusNotFound)
	case codes.AlreadyExists, codes.Aborted:
		http.Error(w, "记录已存在或已更新，请刷新后重试", http.StatusConflict)
	default:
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

func decodeTenantRequest(w http.ResponseWriter, r *http.Request, out any) bool {
	if err := contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, 64<<10), out); err != nil {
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

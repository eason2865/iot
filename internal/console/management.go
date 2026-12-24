package console

import (
	"context"
	"net/http"
	"time"

	"iot/internal/httpkit"
	"iot/internal/instrument"
	"iot/internal/managementroute"
	"iot/internal/managementwire"
	"iot/internal/observability"
)

func (g *gateway) registerManagement(metrics *instrument.Metrics) {
	const base = "/console/api/tenants/{tenant}"
	register := func(pattern, audit string, handle http.HandlerFunc) {
		if audit != "" {
			handle = metrics.ManagementWriteHandler(handle)
		}
		logged := httpkit.SafeHTTPLoggingMiddleware(metrics.HTTPMiddleware()(handle))
		traced := httpkit.SafeHTTPTracingMiddleware("management-api")(observability.RequestIDHTTPMiddleware(logged))
		handle = traced.ServeHTTP
		if audit != "" && g.db != nil {
			handle = g.audited(audit, handle)
		}
		g.mux.HandleFunc(pattern, boundedCoreRequest(handle))
	}

	register("GET "+base+"/devices/{device}/command-request", "", g.lookupCommandRequest)
	register("POST "+base+"/devices/{device}/commands", "command.create", g.createDeviceCommand)
	register("POST "+base+"/devices", "device.register", g.resource(managementwire.RegisterDevice))
	for path, read := range map[string]managementwire.Resource{
		"/overview":                   managementwire.Read(managementwire.TenantOverview),
		"/devices":                    managementwire.Read(managementwire.ListDevices),
		"/devices/{device}":           managementwire.Read(managementwire.GetDevice),
		"/devices/{device}/status":    managementwire.Read(managementwire.GetDeviceStatus),
		"/devices/{device}/telemetry": managementwire.Read(managementwire.ListTelemetry),
		"/devices/{device}/commands":  managementwire.Read(managementwire.ListCommands),
		"/commands":                   managementwire.Read(managementwire.ListCommands),
		"/commands/{command}":         managementwire.Read(managementwire.GetCommand),
	} {
		register("GET "+base+path, "", g.resource(read))
	}
}

func (g *gateway) resource(handle managementwire.Resource) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenant := r.PathValue("tenant")
		grant, ok := current(r).Tenants[tenant]
		if !ok || (r.Method == http.MethodPost && !grant.RegisterDevices) {
			http.Error(w, "没有此操作权限", http.StatusForbidden)
			return
		}
		if _, configured := g.Tenants[tenant]; !configured || g.core == nil {
			http.Error(w, "设备服务暂不可用", http.StatusServiceUnavailable)
			return
		}
		params, err := managementroute.ConsoleManagementRequest(r)
		if err != nil {
			managementwire.WriteResult(w, http.StatusBadRequest, map[string]string{"error": err.Error()}, nil)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), managementwire.RequestTimeout)
		defer cancel()
		handle(w, r.WithContext(ctx), g.core, params)
	}
}

// These routes bypass the REST timeout middleware. Bound the RPC and any
// audit preflight together. Allow audit finalization and the HTTP flush to
// finish even when Core consumes the entire request budget.
func boundedCoreRequest(next http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !extendWriteDeadline(w, managementwire.RPCTimeout+auditFinishTimeout+2*time.Second) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), managementwire.RPCTimeout)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	}
}

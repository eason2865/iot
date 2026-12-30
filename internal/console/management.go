package console

import (
	"context"
	"net/http"
	"time"

	"iot/internal/contracts"
	"iot/internal/httpkit"
	"iot/internal/instrument"
	"iot/internal/managementroute"
	"iot/internal/managementwire"
	"iot/internal/observability"
)

func (g *gateway) registerManagement(metrics *instrument.Metrics) {
	const base = "/console/api/tenants/{tenant}"
	register := func(pattern string, audit auditRule, handle http.HandlerFunc) {
		if audit.action != "" {
			handle = metrics.ManagementWriteHandler(handle)
		}
		logged := httpkit.SafeHTTPLoggingMiddleware(metrics.HTTPMiddleware()(handle))
		traced := httpkit.SafeHTTPTracingMiddleware("management-api")(observability.RequestIDHTTPMiddleware(logged))
		handle = traced.ServeHTTP
		g.mux.HandleFunc(pattern, boundedCoreRequest(g.audited(audit, handle)))
	}

	register("GET "+base+"/devices/{device}/command-request", auditRule{}, g.lookupCommandRequest)
	register("POST "+base+"/devices/{device}/commands", auditRule{action: "command.create", path: "device"}, g.createDeviceCommand)
	register("POST "+base+"/devices", auditRule{action: "device.register", field: "deviceId", limit: contracts.MaxJSONBBytes}, g.resource("device:create", managementwire.RegisterDevice))
	for path, route := range map[string]struct {
		permission string
		read       managementwire.Resource
	}{
		"/overview":                   {"overview:view", managementwire.Read(managementwire.TenantOverview)},
		"/devices":                    {"device:view", managementwire.Read(managementwire.ListDevices)},
		"/devices/{device}":           {"device:view", managementwire.Read(managementwire.GetDevice)},
		"/devices/{device}/status":    {"device:view", managementwire.Read(managementwire.GetDeviceStatus)},
		"/devices/{device}/telemetry": {"device:view", managementwire.Read(managementwire.ListTelemetry)},
		"/devices/{device}/commands":  {"command:view", managementwire.Read(managementwire.ListCommands)},
		"/commands":                   {"command:view", managementwire.Read(managementwire.ListCommands)},
		"/commands/{command}":         {"command:view", managementwire.Read(managementwire.GetCommand)},
	} {
		register("GET "+base+path, auditRule{}, g.resource(route.permission, route.read))
	}
}

func (g *gateway) resource(permission string, handle managementwire.Resource) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenant := r.PathValue("tenant")
		if !requirePermission(w, r, permission) {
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

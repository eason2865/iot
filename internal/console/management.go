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
		g.mux.HandleFunc(pattern, g.boundedRoute(audit, handle))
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

const responseFlushTimeout = 2 * time.Second

// These routes bypass the REST timeout middleware. Bound the preflight and
// upstream work together, reserving time for the detached audit and HTTP flush.
func (g *gateway) boundedRoute(rule auditRule, handle http.HandlerFunc, writeTimeout ...time.Duration) http.HandlerFunc {
	work, finish := managementwire.RPCTimeout, time.Duration(0)
	if g.db != nil && rule.action != "" {
		work += auditStartTimeout
		finish = auditFinishTimeout
	}
	if len(writeTimeout) > 0 {
		// Long-running endpoints specify the full HTTP write budget.
		work = writeTimeout[0] - finish - responseFlushTimeout
	}
	next := g.audited(rule, handle)
	return func(w http.ResponseWriter, r *http.Request) {
		if !extendWriteDeadline(w, work+finish+responseFlushTimeout) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), work)
		defer cancel()
		next(w, r.WithContext(ctx))
	}
}

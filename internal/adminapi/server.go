package adminapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/go-kratos/kratos/v3"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"google.golang.org/grpc/status"

	"iot/internal/console"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/httpkit"
	"iot/internal/instrument"
	"iot/internal/kafkaclient"
	"iot/internal/managementroute"
	"iot/internal/managementwire"
	"iot/internal/observability"
	"iot/internal/runtimeconfig"
	corev1 "iot/proto/core/v1"
)

// maxRequestBodyBytes caps every management API request body at 1 MiB. All
// bodies here are small JSON documents (tenant/device/command/telemetry
// envelopes); without a cap a client could force unbounded memory use while
// the handler decodes.
const maxRequestBodyBytes = 1 << 20

type Server struct {
	rpc     corev1.CoreServiceClient
	metrics *instrument.Metrics
}

// limitRequestBodyMiddleware enforces maxRequestBodyBytes centrally, so no
// handler can forget to bound its decode. Handlers see an error from
// MaxBytesReader when the limit is exceeded.
func limitRequestBodyMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
		}
		next.ServeHTTP(w, r)
	})
}

func Run() error {
	if err := kafkaclient.Validate(); err != nil {
		return err
	}
	observability.ConfigureStdLogger("management-api")
	observability.StartTracing("management-api")
	defer observability.StopTracing()
	metrics := instrument.NewMetrics()
	client, err := newRPCClient(metrics)
	if err != nil {
		return err
	}
	defer client.Close()

	// MANAGEMENT_API_TOKEN is the global service token. MANAGEMENT_API_TOKENS
	// optionally adds tenant-bound tokens as a JSON map {"token":"tenantId"};
	// such a token may only touch requests naming its own tenant.
	tenantTokens, err := httpkit.ParseTenantBoundTokens(runtimeconfig.EnvOrDefault("MANAGEMENT_API_TOKENS", ""))
	if err != nil {
		return fmt.Errorf("invalid MANAGEMENT_API_TOKENS configuration")
	}
	commandReads, err := httpkit.ParseTenantBoundTokens(runtimeconfig.EnvOrDefault("MANAGEMENT_COMMAND_READ_TOKENS", ""))
	if err != nil {
		return fmt.Errorf("invalid MANAGEMENT_COMMAND_READ_TOKENS configuration")
	}
	globalToken := runtimeconfig.EnvOrDefault("MANAGEMENT_API_TOKEN", "")
	for key := range commandReads {
		if key == globalToken || tenantTokens[key] != "" {
			return fmt.Errorf("command-read credentials must be distinct from management tokens")
		}
	}
	if os.Getenv("CONSOLE_CONFIG") != "" && tenantTokens[globalToken] != "" {
		return fmt.Errorf("console tenant tokens must be distinct from the global management token")
	}
	var consoleDB *sql.DB
	if dsn := os.Getenv("CONSOLE_DB_DSN"); dsn != "" {
		consoleDB, err = sql.Open("pgx", dsn)
		if err != nil {
			return fmt.Errorf("invalid console database configuration")
		}
		defer consoleDB.Close()
		if err := runtimeconfig.ConfigurePostgresPool(consoleDB, 12); err != nil {
			return err
		}
		metrics.RegisterPool(consoleDB, "console")
	}
	api := &Server{rpc: corev1.NewCoreServiceClient(client), metrics: metrics}
	routes, err := console.Wrap(api.managementHandler(httpkit.BearerTokenMiddlewareWithTenants(globalToken, tenantTokens, commandReads)), os.Getenv("CONSOLE_CONFIG"), runtimeconfig.EnvOrDefault("CONSOLE_AGENT_URL", "http://ops-agent:8084"), tenantTokens, consoleDB, client, metrics)
	if err != nil {
		return err
	}
	srv := managementServer(routes)
	metricsServer := khttp.NewServer(
		khttp.Address(fmt.Sprintf("%s:%d", managementAPIMetricsHost(), managementAPIMetricsPort())),
		khttp.Timeout(0),
		khttp.NotFoundHandler(http.NotFoundHandler()),
	)
	metricsServer.ReadHeaderTimeout = 5 * time.Second
	metricsServer.Handle(runtimeconfig.EnvOrDefault("MANAGEMENT_API_METRICS_PATH", "/metrics"), metrics.Handler())
	return kratos.New(kratos.Name("management-api"), kratos.Server(srv, metricsServer), kratos.StopTimeout(10*time.Second)).Run()
}

func managementServer(routes http.Handler) *khttp.Server {
	srv := khttp.NewServer(khttp.Address(fmt.Sprintf("%s:%d", listenHost(), listenPort())), khttp.Timeout(0), khttp.StrictSlash(false))
	srv.ReadHeaderTimeout = 5 * time.Second
	srv.ReadTimeout = 10 * time.Second
	srv.WriteTimeout = managementwire.RPCTimeout + 2*time.Second
	srv.IdleTimeout = time.Minute
	srv.HandlePrefix("/", routes)
	return srv
}

type route struct {
	Method, Path string
	Handler      http.HandlerFunc
}

func (s *Server) managementHandler(auth func(http.Handler) http.Handler) http.Handler {
	mux := http.NewServeMux()
	bind := func(r route, budget time.Duration) {
		var h http.Handler = auth(r.Handler)
		if s.metrics != nil {
			h = s.metrics.HTTPMiddleware()(h)
		}
		h = limitRequestBodyMiddleware(observability.RequestIDHTTPMiddleware(httpkit.SafeHTTPLoggingMiddleware(h)))
		mux.HandleFunc(r.Method+" "+r.Path, func(w http.ResponseWriter, req *http.Request) {
			ctx, cancel := context.WithTimeout(req.Context(), budget)
			defer cancel()
			h.ServeHTTP(w, req.WithContext(ctx))
		})
	}
	for _, r := range s.routes() {
		bind(r, managementwire.RequestTimeout)
	}
	bind(s.commandRoute(), managementwire.RPCTimeout+time.Second)
	return httpkit.SafeHTTPTracingMiddleware("management-api")(mux)
}

func (s *Server) commandRoute() route {
	return route{Method: http.MethodPost, Path: "/api/v1/tenants/{tenantId}/devices/{deviceId}/commands", Handler: s.metrics.ManagementWriteHandler(s.createCommandHandler)}
}

func (s *Server) routes() []route {
	return []route{
		{Method: http.MethodGet, Path: "/healthz", Handler: s.healthHandler},
		{Method: http.MethodGet, Path: "/readyz", Handler: s.readyHandler},
		{Method: http.MethodGet, Path: "/schemas/mqtt-envelope.json", Handler: s.mqttEnvelopeSchemaHandler},
		{Method: http.MethodGet, Path: "/api/v1/tenants/{tenantId}/overview", Handler: s.resource(managementwire.Read(managementwire.TenantOverview))},
		{Method: http.MethodPost, Path: "/api/v1/tenants", Handler: s.metrics.ManagementWriteHandler(s.createTenantHandler)},
		{Method: http.MethodGet, Path: "/api/v1/tenants", Handler: s.listTenantsHandler},
		{Method: http.MethodPost, Path: "/api/v1/tenants/{tenantId}/devices", Handler: s.metrics.ManagementWriteHandler(s.resource(managementwire.RegisterDevice))},
		{Method: http.MethodGet, Path: "/api/v1/tenants/{tenantId}/devices", Handler: s.resource(managementwire.Read(managementwire.ListDevices))},
		{Method: http.MethodGet, Path: "/api/v1/tenants/{tenantId}/devices/{deviceId}", Handler: s.resource(managementwire.Read(managementwire.GetDevice))},
		{Method: http.MethodGet, Path: "/api/v1/tenants/{tenantId}/devices/{deviceId}/status", Handler: s.resource(managementwire.Read(managementwire.GetDeviceStatus))},
		{Method: http.MethodGet, Path: "/api/v1/tenants/{tenantId}/devices/{deviceId}/telemetry", Handler: s.resource(managementwire.Read(managementwire.ListTelemetry))},
		{Method: http.MethodPost, Path: "/api/v1/tenants/{tenantId}/devices/{deviceId}/telemetry", Handler: s.metrics.ManagementWriteHandler(s.ingestTelemetryHandler)},
		{Method: http.MethodGet, Path: "/api/v1/tenants/{tenantId}/devices/{deviceId}/commands", Handler: s.resource(managementwire.Read(managementwire.ListCommands))},
		{Method: http.MethodGet, Path: "/api/v1/tenants/{tenantId}/commands", Handler: s.resource(managementwire.Read(managementwire.ListCommands))},
		{Method: http.MethodGet, Path: "/api/v1/tenants/{tenantId}/commands/{commandId}", Handler: s.resource(managementwire.Read(managementwire.GetCommand))},
		{Method: http.MethodPost, Path: "/api/v1/tenants/{tenantId}/devices/{deviceId}/commands/{commandId}/acknowledgements", Handler: s.metrics.ManagementWriteHandler(s.ackCommandHandler)},
	}
}

func (s *Server) healthHandler(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":      "ok",
		"serviceName": "management-api",
	})
}

// readyHandler is the deep readiness probe: management-api is useless without
// its iot-core backend, so it verifies the gRPC path (which in turn reaches
// PostgreSQL) with a bounded ListTenants call. A dead dependency must pull the
// pod out of the Service endpoints instead of letting it black-hole requests
// behind a static "ok".
func (s *Server) readyHandler(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(observability.ProbeContext(r.Context()), 2*time.Second)
	defer cancel()
	if _, err := s.rpc.ListTenants(ctx, &corev1.ListTenantsRequest{PageSize: 1}); err != nil {
		writeError(w, http.StatusServiceUnavailable, "iot-core unreachable: "+status.Convert(err).Message())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":      "ready",
		"serviceName": "management-api",
	})
}

func (s *Server) mqttEnvelopeSchemaHandler(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, contracts.MQTTEnvelopeSchema())
}

func (s *Server) resource(handle managementwire.Resource) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if p, ok := requestParameters(w, r); ok {
			handle(w, r, s.rpc, p)
		}
	}
}

func (s *Server) createTenantHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	resp, err := s.rpc.CreateTenant(r.Context(), &corev1.CreateTenantRequest{Id: req.ID, Name: req.Name})
	if err != nil {
		writeRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, device.Tenant{ID: resp.GetId(), Name: resp.GetName()})
}

func (s *Server) listTenantsHandler(w http.ResponseWriter, r *http.Request) {
	pageSize, cursor, err := pageFromRequest(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	resp, err := s.rpc.ListTenants(r.Context(), &corev1.ListTenantsRequest{PageSize: int32(pageSize), Cursor: cursor})
	if err != nil {
		writeRPCError(w, err)
		return
	}
	tenants := make([]device.Tenant, 0, len(resp.GetTenants()))
	for _, tenant := range resp.GetTenants() {
		tenants = append(tenants, device.Tenant{ID: tenant.GetId(), Name: tenant.GetName()})
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": tenants, "nextCursor": resp.GetNextCursor()})
}

func (s *Server) ingestTelemetryHandler(w http.ResponseWriter, r *http.Request) {
	params, ok := requestParameters(w, r)
	if !ok {
		return
	}
	var req struct {
		MsgID   string          `json:"msgId"`
		Ts      int64           `json:"ts"`
		Type    string          `json:"type"`
		Version string          `json:"version"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	resp, err := s.rpc.IngestTelemetry(r.Context(), &corev1.IngestTelemetryRequest{
		MsgId:    req.MsgID,
		TenantId: params.TenantID,
		DeviceId: params.DeviceID,
		Ts:       req.Ts,
		Type:     req.Type,
		Version:  req.Version,
		Payload:  []byte(req.Payload),
	})
	if err != nil {
		writeRPCError(w, err)
		return
	}
	if resp.GetRecord() == nil {
		// Core acknowledged a retained receipt after the raw data was archived.
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusAccepted, managementwire.Telemetry(resp.GetRecord()))
}

func (s *Server) createCommandHandler(w http.ResponseWriter, r *http.Request) {
	params, ok := requestParameters(w, r)
	if !ok {
		return
	}
	var req managementwire.CommandRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	command, err := managementwire.SubmitCommand(r.Context(), s.rpc, params.TenantID, params.DeviceID, r.Header.Get("Idempotency-Key"), req)
	managementwire.WriteResult(w, http.StatusCreated, command, err)
}

func pageFromRequest(r *http.Request) (int, string, error) {
	params, err := managementroute.ManagementRequest(r)
	if err != nil {
		return 0, "", err
	}
	page, err := managementwire.Pagination(params)
	return page.Size, page.Cursor, err
}

func requestParameters(w http.ResponseWriter, r *http.Request) (managementroute.ManagementParameters, bool) {
	params, err := managementroute.ManagementRequest(r)
	if err != nil {
		code := http.StatusBadRequest
		if contracts.IsNotFound(err) {
			code = 404
		}
		writeError(w, code, err.Error())
		return params, false
	}
	return params, true
}

func (s *Server) ackCommandHandler(w http.ResponseWriter, r *http.Request) {
	params, ok := requestParameters(w, r)
	if !ok {
		return
	}
	var req contracts.CommandResult
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, 400, err.Error())
		return
	}
	resp, err := s.rpc.AckCommand(r.Context(), &corev1.AckCommandRequest{Id: params.CommandID, TenantId: params.TenantID, DeviceId: params.DeviceID, Result: &corev1.CommandResult{Status: string(req.Status), ErrorCode: req.ErrorCode, Payload: req.Payload}})
	if err != nil {
		writeRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, managementwire.Command(resp.GetCommand()))
}

func managementAPIMetricsHost() string {
	return runtimeconfig.EnvOrDefault("MANAGEMENT_API_METRICS_HOST", "0.0.0.0")
}

func managementAPIMetricsPort() int {
	return runtimeconfig.Int("MANAGEMENT_API_METRICS_PORT", 9100)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// writeRPCError maps an iot-core gRPC error onto the REST surface. The mapping
// is by status code, never by message text: matching on substrings previously
// turned "tenantId contains invalid MQTT topic characters" into 502 Bad Gateway
// (no pattern matched) and "command does not belong to device" into 502 as well.
func writeRPCError(w http.ResponseWriter, err error) {
	writeError(w, managementwire.HTTPStatus(err), status.Convert(err).Message())
}

func decodeJSON(r *http.Request, dst any) error { return contracts.DecodeRequestJSON(r.Body, dst) }

func listenHost() string {
	return runtimeconfig.ListenHost("LISTEN_ADDR", "0.0.0.0")
}

func listenPort() int {
	return runtimeconfig.ListenPort("LISTEN_ADDR", "PORT", 8080)
}

package adminapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"iot/internal/kafkaclient"

	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/httpx"
	"github.com/zeromicro/go-zero/rest/router"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc/status"

	"iot/internal/console"
	"iot/internal/contracts"
	"iot/internal/managementwire"
	"iot/internal/observability"
	"iot/internal/platform"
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
	metrics *platform.Metrics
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
	client, err := newRPCClient()
	if err != nil {
		return err
	}
	defer client.Conn().Close()

	observability.ConfigureStdLogger("management-api")
	observability.StartTracing("management-api")
	defer observability.StopTracing()
	metrics := platform.NewMetrics()
	// MANAGEMENT_API_TOKEN is the global service token. MANAGEMENT_API_TOKENS
	// optionally adds tenant-bound tokens as a JSON map {"token":"tenantId"};
	// such a token may only touch requests naming its own tenant.
	tenantTokens, err := platform.ParseTenantBoundTokens(runtimeconfig.EnvOrDefault("MANAGEMENT_API_TOKENS", ""))
	if err != nil {
		return fmt.Errorf("invalid MANAGEMENT_API_TOKENS configuration")
	}
	commandReads, err := platform.ParseTenantBoundTokens(runtimeconfig.EnvOrDefault("MANAGEMENT_COMMAND_READ_TOKENS", ""))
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
	routes, err := console.Wrap(router.NewRouter(), os.Getenv("CONSOLE_CONFIG"), runtimeconfig.EnvOrDefault("CONSOLE_AGENT_URL", "http://ops-agent:8084"), tenantTokens, consoleDB, client.Conn(), metrics)
	if err != nil {
		return err
	}
	httpServer := managementServer(routes)
	httpServer.Use(rest.ToMiddleware(limitRequestBodyMiddleware))
	httpServer.Use(rest.ToMiddleware(observability.RequestIDHTTPMiddleware))
	httpServer.Use(rest.ToMiddleware(platform.SafeHTTPLoggingMiddleware))
	httpServer.Use(rest.ToMiddleware(metrics.HTTPMiddleware()))
	httpServer.Use(rest.ToMiddleware(platform.BearerTokenMiddlewareWithTenants(globalToken, tenantTokens, commandReads)))
	defer httpServer.Stop()

	go serveManagementAPIMetrics(metrics.Handler(), managementAPIMetricsHost(), managementAPIMetricsPort(), runtimeconfig.EnvOrDefault("MANAGEMENT_API_METRICS_PATH", "/metrics"))

	api := &Server{
		rpc:     corev1.NewCoreServiceClient(client.Conn()),
		metrics: metrics,
	}
	api.registerRoutes(httpServer)
	httpServer.Start()
	return nil
}

func newManagementHTTPServer() *rest.Server {
	return managementServer(router.NewRouter())
}

func managementServer(routes httpx.Router) *rest.Server {
	// The framework installs its raw-URL trace handler on 404 independently of
	// Middlewares.Trace. Supply a router with a safe fallback as well as the
	// normal middleware, so unknown paths cannot leak through that second path.
	routes.SetNotFoundHandler(platform.SafeHTTPTracingMiddleware("management-api")(http.NotFoundHandler()))
	server := rest.MustNewServer(managementHTTPConf(), rest.WithRouter(routes))
	server.Use(rest.ToMiddleware(platform.SafeHTTPTracingMiddleware("management-api")))
	return server
}

func managementHTTPConf() rest.RestConf {
	return rest.RestConf{
		ServiceConf: service.ServiceConf{
			Name:      "management-api",
			Telemetry: observability.TraceConfig("management-api"),
		},
		Host:    listenHost(),
		Port:    listenPort(),
		Timeout: managementwire.RequestTimeout.Milliseconds(),
		Middlewares: rest.MiddlewaresConf{
			Trace:      false, // SafeHTTPTracingMiddleware uses an attribute allowlist.
			Log:        false,
			Prometheus: true,
			Recover:    false, // SafeHTTPLoggingMiddleware also handles panics.
			Metrics:    true,
			Timeout:    true,
		},
		TraceIgnorePaths: []string{"/healthz", "/readyz", "/metrics"},
	}
}

func newRPCClient() (zrpc.Client, error) {
	conf := rpcClientConf()
	tlsCreds, err := platform.GRPCClientTLSCredentials()
	if err != nil {
		return nil, err
	}
	clientOpts := []zrpc.ClientOption{zrpc.WithUnaryClientInterceptor(observability.UnaryClientRequestIDInterceptor())}
	if tlsCreds != nil {
		clientOpts = append(clientOpts, zrpc.WithTransportCredentials(tlsCreds))
	}
	var lastErr error
	for attempt := 0; attempt < 30; attempt++ {
		client, err := zrpc.NewClient(conf, clientOpts...)
		if err == nil {
			return client, nil
		}
		lastErr = err
		time.Sleep(1 * time.Second)
	}
	return nil, lastErr
}

func rpcClientConf() zrpc.RpcClientConf {
	conf := zrpc.NewDirectClientConf(
		runtimeconfig.SplitCSV(runtimeconfig.EnvOrDefault("IOT_CORE_ENDPOINTS", "127.0.0.1:9001")),
		"management-api",
		"",
	)
	conf.Timeout = managementwire.RPCTimeout.Milliseconds()
	conf.Middlewares.Timeout = true
	conf.Middlewares.Trace = true
	conf.Middlewares.Duration = false // Logs full protobuf bodies, including device secrets.
	return conf
}

func (s *Server) registerRoutes(server *rest.Server) {
	server.AddRoutes(s.routes())
	// Let Core finish or return a typed timeout before the REST middleware
	// cuts off the response. Ordinary reads keep their shorter budget.
	server.AddRoute(s.commandRoute(), rest.WithTimeout(managementwire.RPCTimeout+time.Second))
}

func (s *Server) commandRoute() rest.Route {
	return rest.Route{Method: http.MethodPost, Path: "/api/v1/tenants/:tenantId/devices/:deviceId/commands", Handler: s.metrics.ManagementWriteHandler(s.createCommandHandler)}
}

func (s *Server) routes() []rest.Route {
	return []rest.Route{
		{Method: http.MethodGet, Path: "/healthz", Handler: s.healthHandler},
		{Method: http.MethodGet, Path: "/readyz", Handler: s.readyHandler},
		{Method: http.MethodGet, Path: "/schemas/mqtt-envelope.json", Handler: s.mqttEnvelopeSchemaHandler},
		{Method: http.MethodGet, Path: "/api/v1/tenants/:tenantId/overview", Handler: s.resource(managementwire.Read(managementwire.TenantOverview))},
		{Method: http.MethodPost, Path: "/api/v1/tenants", Handler: s.metrics.ManagementWriteHandler(s.createTenantHandler)},
		{Method: http.MethodGet, Path: "/api/v1/tenants", Handler: s.listTenantsHandler},
		{Method: http.MethodPost, Path: "/api/v1/tenants/:tenantId/devices", Handler: s.metrics.ManagementWriteHandler(s.resource(managementwire.RegisterDevice))},
		{Method: http.MethodGet, Path: "/api/v1/tenants/:tenantId/devices", Handler: s.resource(managementwire.Read(managementwire.ListDevices))},
		{Method: http.MethodGet, Path: "/api/v1/tenants/:tenantId/devices/:deviceId", Handler: s.resource(managementwire.Read(managementwire.GetDevice))},
		{Method: http.MethodGet, Path: "/api/v1/tenants/:tenantId/devices/:deviceId/status", Handler: s.resource(managementwire.Read(managementwire.GetDeviceStatus))},
		{Method: http.MethodGet, Path: "/api/v1/tenants/:tenantId/devices/:deviceId/telemetry", Handler: s.resource(managementwire.Read(managementwire.ListTelemetry))},
		{Method: http.MethodPost, Path: "/api/v1/tenants/:tenantId/devices/:deviceId/telemetry", Handler: s.metrics.ManagementWriteHandler(s.ingestTelemetryHandler)},
		{Method: http.MethodGet, Path: "/api/v1/tenants/:tenantId/devices/:deviceId/commands", Handler: s.resource(managementwire.Read(managementwire.ListCommands))},
		{Method: http.MethodGet, Path: "/api/v1/tenants/:tenantId/commands", Handler: s.resource(managementwire.Read(managementwire.ListCommands))},
		{Method: http.MethodGet, Path: "/api/v1/tenants/:tenantId/commands/:commandId", Handler: s.resource(managementwire.Read(managementwire.GetCommand))},
		{Method: http.MethodPost, Path: "/api/v1/tenants/:tenantId/devices/:deviceId/commands/:commandId/acknowledgements", Handler: s.metrics.ManagementWriteHandler(s.ackCommandHandler)},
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
	writeJSON(w, http.StatusCreated, platform.Tenant{ID: resp.GetId(), Name: resp.GetName()})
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
	tenants := make([]platform.Tenant, 0, len(resp.GetTenants()))
	for _, tenant := range resp.GetTenants() {
		tenants = append(tenants, platform.Tenant{ID: tenant.GetId(), Name: tenant.GetName()})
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
	params, err := platform.ManagementRequest(r)
	if err != nil {
		return 0, "", err
	}
	page, err := managementwire.Pagination(params)
	return page.Size, page.Cursor, err
}

func requestParameters(w http.ResponseWriter, r *http.Request) (platform.ManagementParameters, bool) {
	params, err := platform.ManagementRequest(r)
	if err != nil {
		code := http.StatusBadRequest
		if platform.IsNotFound(err) {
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

func serveManagementAPIMetrics(handler http.Handler, host string, port int, path string) {
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	addr := fmt.Sprintf("%s:%d", host, port)
	log.Printf("starting management-api metrics server at %s%s", addr, path)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Printf("management-api metrics server stopped: %v", err)
	}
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

package instrument

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"iot/internal/contracts"
	"iot/internal/managementroute"
)

type Metrics struct {
	pipeline                *prometheus.HistogramVec
	kafkaSetup              prometheus.Gauge
	workerComponents        *prometheus.GaugeVec
	lastFetch, fetchErrors  *prometheus.GaugeVec
	firstResults            *prometheus.CounterVec
	registry                *prometheus.Registry
	commandLatency          prometheus.Histogram
	otaNotificationFailures prometheus.Counter
	commandTimeouts         *prometheus.CounterVec
	httpRequestsTotal       *prometheus.CounterVec
	httpRequestDuration     *prometheus.HistogramVec
	grpcRequestsTotal       *prometheus.CounterVec
	grpcRequestDuration     *prometheus.HistogramVec
	tenantsTotal            *prometheus.CounterVec
	devicesTotal            *prometheus.CounterVec
	telemetryIngestedTotal  *prometheus.CounterVec
	commandsTotal           *prometheus.CounterVec
	kafkaPublishTotal       *prometheus.CounterVec
	dlqPublishTotal         *prometheus.CounterVec
	mqttBridgeTotal         *prometheus.CounterVec
	deviceWorkerTotal       *prometheus.CounterVec
	tdengineWriteTotal      *prometheus.CounterVec
	demoEventsTotal         *prometheus.CounterVec
	demoTopologyTenants     prometheus.Gauge
	demoTopologyDevices     prometheus.Gauge
	demoTopologyAgents      prometheus.Gauge
}

func NewMetrics() *Metrics {
	registry := prometheus.NewRegistry()
	m := &Metrics{
		registry: registry,
		pipeline: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "iot_pipeline_duration_seconds", Help: "Elapsed time at each message processing stage, including failed attempts. Kafka age includes local queueing. Worker receipt reads, TDengine writes and confirmation timings are per operation, including batches.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 20, 60},
		}, []string{"stage"}),
		httpRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_http_requests_total",
			Help: "Total number of HTTP requests handled by the service.",
		}, []string{"route", "method", "status"}),
		httpRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "iot_http_request_duration_seconds",
			Help:    "HTTP request duration in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route", "method", "status"}),
		grpcRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_grpc_requests_total",
			Help: "Total number of gRPC requests handled by the service.",
		}, []string{"method", "code"}),
		grpcRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "iot_grpc_request_duration_seconds",
			Help:    "gRPC request duration in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "code"}),
		tenantsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_tenants_total",
			Help: "Tenant operation counts.",
		}, []string{"result"}),
		devicesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_devices_total",
			Help: "Device operation counts.",
		}, []string{"result"}),
		telemetryIngestedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_telemetry_ingested_total",
			Help: "Telemetry operation counts.",
		}, []string{"result"}),
		commandsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_commands_total",
			Help: "Command operation counts.",
		}, []string{"kind", "result"}),
		kafkaPublishTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_kafka_publish_total",
			Help: "Kafka publish counts.",
		}, []string{"kind", "result"}),
		dlqPublishTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_dlq_publish_total",
			Help: "Dead-letter publish counts by pipeline stage. result=error means the message was not dead-lettered.",
		}, []string{"stage", "result"}),
		mqttBridgeTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_mqtt_bridge_total",
			Help: "MQTT bridge message counts.",
		}, []string{"result"}),
		deviceWorkerTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_device_worker_total",
			Help: "Device worker pipeline event counts.",
		}, []string{"kind", "result"}),
		tdengineWriteTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_tdengine_write_total",
			Help: "Successful telemetry envelopes or failed TDengine write requests.",
		}, []string{"result"}),
		demoEventsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_demo_events_total",
			Help: "Demo simulator event counts.",
		}, []string{"kind", "result"}),
		demoTopologyTenants: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "iot_demo_topology_tenants",
			Help: "Number of tenants prepared by the demo simulator.",
		}),
		demoTopologyDevices: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "iot_demo_topology_devices",
			Help: "Number of devices prepared by the demo simulator.",
		}),
		demoTopologyAgents: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "iot_demo_topology_agents",
			Help: "Number of active tenant MQTT agents in the demo simulator.",
		}),
	}

	registry.MustRegister(
		m.pipeline,
		prometheus.NewGoCollector(),
		prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}),
		m.httpRequestsTotal,
		m.httpRequestDuration,
		m.grpcRequestsTotal,
		m.grpcRequestDuration,
		m.tenantsTotal,
		m.devicesTotal,
		m.telemetryIngestedTotal,
		m.commandsTotal,
		m.kafkaPublishTotal,
		m.dlqPublishTotal,
		m.mqttBridgeTotal,
		m.deviceWorkerTotal,
		m.tdengineWriteTotal,
		m.demoEventsTotal,
		m.demoTopologyTenants,
		m.demoTopologyDevices,
		m.demoTopologyAgents,
	)
	m.commandLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "iot_command_result_duration_seconds", Help: "Time from creation to the first persisted device result, including late results.",
		Buckets: []float64{.05, .1, .25, .5, 1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 1800, 3600, 21600, 86400},
	})
	m.otaNotificationFailures = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "iot_ota_notification_failures_total", Help: "Failed attempts to create OTA check commands.",
	})
	m.commandTimeouts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "iot_command_timeouts_total", Help: "Command timeout transitions by reason.",
	}, []string{"reason"})
	m.kafkaSetup = prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_kafka_setup_issue", Help: "Kafka initialization: 0 ready, 1 waiting, 2 configuration conflict requiring restart."})
	m.firstResults = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "iot_command_first_results_total", Help: "First persisted device result by execution outcome and timeliness."}, []string{"status", "timing"})
	for _, status := range []string{"acked", "failed"} {
		for _, timing := range []string{"on_time", "late"} {
			m.firstResults.WithLabelValues(status, timing).Add(0)
		}
	}
	m.workerComponents = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "iot_worker_component_up", Help: "Worker MQTT subscription readiness, Kafka reader loops, TDengine schema readiness and most recent write outcome."}, []string{"component"})
	m.lastFetch = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "iot_kafka_last_fetch_timestamp_seconds", Help: "Unix time of the last message fetched per consumer, zero before the first message. Idle topics do not advance."}, []string{"kind"})
	m.fetchErrors = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "iot_kafka_consecutive_fetch_errors", Help: "Consecutive failed fetch calls since the last message, excluding shutdown."}, []string{"kind"})
	m.registry.MustRegister(m.lastFetch, m.fetchErrors, m.workerComponents, m.kafkaSetup, m.firstResults, m.commandLatency, m.otaNotificationFailures, m.commandTimeouts)
	m.seedSeries()
	return m
}

func (m *Metrics) Registry() *prometheus.Registry {
	if m == nil {
		return nil
	}
	return m.registry
}

func (m *Metrics) Handler() http.Handler {
	if m == nil || m.registry == nil {
		return http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	}
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) HTTPMiddleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/metrics" {
				next.ServeHTTP(w, r)
				return
			}
			start := time.Now()
			rw := &observedResponseWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rw, r)
			route := RouteLabel(r.URL.Path)
			m.ObserveHTTPRequest(route, r.Method, rw.status, time.Since(start))
		})
	}
}

func (m *Metrics) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		code := status.Code(err).String()
		if m != nil {
			m.grpcRequestsTotal.WithLabelValues(info.FullMethod, code).Inc()
			m.grpcRequestDuration.WithLabelValues(info.FullMethod, code).Observe(time.Since(start).Seconds())
		}
		return resp, err
	}
}

func (m *Metrics) ObserveHTTPRequest(route, method string, status int, duration time.Duration) {
	if m == nil {
		return
	}
	labels := prometheus.Labels{
		"route":  route,
		"method": method,
		"status": statusLabel(status),
	}
	m.httpRequestsTotal.With(labels).Inc()
	m.httpRequestDuration.With(labels).Observe(duration.Seconds())
}

// ManagementWriteHandler counts outcomes of the gateway's registered write routes.
func (m *Metrics) ManagementWriteHandler(handler http.HandlerFunc) http.HandlerFunc {
	if m == nil {
		return handler
	}
	return func(w http.ResponseWriter, r *http.Request) {
		rw := &observedResponseWriter{ResponseWriter: w, status: http.StatusOK}
		handler(rw, r)
		m.observeManagementWrite(RouteLabel(r.URL.Path), rw.status)
	}
}

func (m *Metrics) observeManagementWrite(route string, status int) {
	result := "ok"
	if status >= 400 {
		result = "error"
	}
	switch route {
	case "/api/v1/tenants":
		incCounterVec(m.tenantsTotal, result)
	case "/api/v1/tenants/{tenantId}/devices":
		incCounterVec(m.devicesTotal, result)
	case "/api/v1/tenants/{tenantId}/devices/{deviceId}/telemetry":
		incCounterVec(m.telemetryIngestedTotal, result)
	case "/api/v1/tenants/{tenantId}/devices/{deviceId}/commands":
		incCounterVec(m.commandsTotal, "created", result)
	case "/api/v1/tenants/{tenantId}/devices/{deviceId}/commands/{commandId}/acknowledgements":
		incCounterVec(m.commandsTotal, "acked", result)
	}
}

func (m *Metrics) IncKafkaPublish(kind, result string) {
	if m == nil {
		return
	}
	incCounterVec(m.kafkaPublishTotal, kind, result)
}

// IncDLQPublish counts one dead-letter attempt for a pipeline stage. stage is
// one of the Stage* constants; result is "ok" or "error".
func (m *Metrics) IncDLQPublish(stage, result string) {
	incCounterVec(m.dlqPublishTotal, stage, result)
}

func (m *Metrics) IncMQTTBridge(result string) {
	incCounterVec(m.mqttBridgeTotal, result)
}

// Count both attempts and rows so partial batches do not skew fallback rates.
func (m *Metrics) ObserveTelemetryBatch(outcome string, size int) {
	if m == nil || m.deviceWorkerTotal == nil {
		return
	}
	m.deviceWorkerTotal.WithLabelValues("telemetry_batch", outcome).Inc()
	m.deviceWorkerTotal.WithLabelValues("telemetry_batch_rows", outcome).Add(float64(size))
}

func (m *Metrics) IncDeviceWorker(kind, result string) {
	if m == nil {
		return
	}
	incCounterVec(m.deviceWorkerTotal, kind, result)
}

// Bind labels once per reader generation, retaining the series across rejoins.
func (m *Metrics) FetchObserver(kind string) func(error) {
	if m == nil || m.lastFetch == nil {
		return func(error) {}
	}
	last, failures := m.lastFetch.WithLabelValues(kind), m.fetchErrors.WithLabelValues(kind)
	return func(err error) {
		if err != nil {
			failures.Inc()
			return
		}
		last.SetToCurrentTime()
		failures.Set(0)
	}
}

func (m *Metrics) SetWorkerComponent(component string, up bool) {
	if m == nil || m.workerComponents == nil {
		return
	}
	var n float64
	if up {
		n = 1
	}
	m.workerComponents.WithLabelValues(component).Set(n)
}

func (m *Metrics) ObserveTDengineWrite(records int, err error) {
	if m == nil || m.tdengineWriteTotal == nil {
		return
	}
	if err != nil {
		m.SetWorkerComponent("tdengine_write", false)
		m.tdengineWriteTotal.WithLabelValues("error").Inc()
		return
	}
	m.SetWorkerComponent("tdengine_write", true)
	m.tdengineWriteTotal.WithLabelValues("ok").Add(float64(records))
}

func (m *Metrics) IncDemo(kind, result string) {
	incCounterVec(m.demoEventsTotal, kind, result)
}

func (m *Metrics) SetDemoTopology(tenants, devices, agents int) {
	if m == nil {
		return
	}
	m.demoTopologyTenants.Set(float64(tenants))
	m.demoTopologyDevices.Set(float64(devices))
	m.demoTopologyAgents.Set(float64(agents))
}

func (m *Metrics) seedSeries() {
	if m == nil {
		return
	}
	for _, reason := range []string{"delivery_unknown", "ack_deadline_elapsed"} {
		m.commandTimeouts.WithLabelValues(reason).Add(0)
	}
	results := []string{"ok", "error"}
	for _, result := range results {
		m.tenantsTotal.WithLabelValues(result).Add(0)
		m.devicesTotal.WithLabelValues(result).Add(0)
		m.telemetryIngestedTotal.WithLabelValues(result).Add(0)
		m.mqttBridgeTotal.WithLabelValues(result).Add(0)
		m.tdengineWriteTotal.WithLabelValues(result).Add(0)
	}
	for _, kind := range []string{"created", "acked"} {
		for _, result := range results {
			m.commandsTotal.WithLabelValues(kind, result).Add(0)
		}
	}
	for _, kind := range []string{"telemetry", "command"} {
		for _, result := range results {
			m.kafkaPublishTotal.WithLabelValues(kind, result).Add(0)
		}
	}
	for _, stage := range contracts.DeadLetterStages() {
		for _, result := range results {
			m.dlqPublishTotal.WithLabelValues(stage, result).Add(0)
		}
	}
	for _, kind := range []string{"telemetry", "command", "ack"} {
		for _, result := range results {
			m.deviceWorkerTotal.WithLabelValues(kind, result).Add(0)
		}
	}
	for _, result := range []string{"ok", "permanent_error", "transient_error", "mark_error", "scan_error"} {
		m.deviceWorkerTotal.WithLabelValues("telemetry_compensate", result).Add(0)
	}
	// Less frequent outcomes are seeded explicitly so alert expressions can
	// reference them before the first occurrence.
	for _, outcome := range []string{"mark_error", "deferred"} {
		m.deviceWorkerTotal.WithLabelValues("telemetry", outcome).Add(0)
	}
	for _, outcome := range []string{"filtered", "duplicate"} {
		m.deviceWorkerTotal.WithLabelValues("telemetry", outcome).Add(0)
		m.deviceWorkerTotal.WithLabelValues("command", outcome).Add(0)
	}
	for _, kind := range []string{"topology", "telemetry", "command", "ack"} {
		for _, result := range results {
			m.demoEventsTotal.WithLabelValues(kind, result).Add(0)
		}
	}
	for _, method := range []string{
		"/core.v1.CoreService/CreateTenant",
		"/core.v1.CoreService/ListTenants",
		"/core.v1.CoreService/CreateDevice",
		"/core.v1.CoreService/ListDevices",
		"/core.v1.CoreService/GetDevice",
		"/core.v1.CoreService/GetDeviceStatus",
		"/core.v1.CoreService/ListTelemetry",
		"/core.v1.CoreService/IngestTelemetry",
		"/core.v1.CoreService/CreateCommand",
		"/core.v1.CoreService/ListCommands",
		"/core.v1.CoreService/GetCommand",
		"/core.v1.CoreService/AckCommand",
	} {
		for _, code := range []string{"OK", "InvalidArgument", "NotFound", "AlreadyExists", "Internal", "Unavailable"} {
			m.grpcRequestsTotal.WithLabelValues(method, code).Add(0)
		}
	}
}

func incCounterVec(vec *prometheus.CounterVec, labels ...string) {
	if vec == nil {
		return
	}
	vec.WithLabelValues(labels...).Inc()
}

func statusLabel(status int) string {
	switch {
	case status >= 200 && status < 300:
		return "2xx"
	case status >= 300 && status < 400:
		return "3xx"
	case status >= 400 && status < 500:
		return "4xx"
	case status >= 500:
		return "5xx"
	default:
		return "unknown"
	}
}

func RouteLabel(path string) string {
	switch path {
	case "/healthz", "/readyz", "/metrics", "/schemas/mqtt-envelope.json":
		return path
	}
	if tail, ok := strings.CutPrefix(path, "/console/api/tenants/"); ok {
		path = "/api/v1/tenants/" + tail
	}
	r := &http.Request{Method: http.MethodGet, URL: &url.URL{Path: path}}
	p, err := managementroute.ManagementRequest(r)
	if err != nil {
		return "other"
	}
	prefix := "/api/v1/tenants/{tenantId}"
	switch p.Resource {
	case "tenants":
		return "/api/v1/tenants"
	case "overview", "devices":
		return prefix + "/" + p.Resource
	case "device":
		return prefix + "/devices/{deviceId}"
	case "status", "telemetry":
		return prefix + "/devices/{deviceId}/" + p.Resource
	case "deviceCommands":
		return prefix + "/devices/{deviceId}/commands"
	case "commands":
		return prefix + "/commands"
	case "command":
		return prefix + "/commands/{commandId}"
	case "acknowledgements":
		return prefix + "/devices/{deviceId}/commands/{commandId}/acknowledgements"
	}
	return "other"
}

// Stage names are fixed at call sites. Do not label measurements by device or message ID.
func (m *Metrics) ObserveStage(stage string, start time.Time) {
	if m == nil || m.pipeline == nil || start.IsZero() {
		return
	}
	m.ObserveDuration(stage, time.Since(start))
}

func (m *Metrics) ObserveDuration(stage string, elapsed time.Duration) {
	if m != nil && m.pipeline != nil && elapsed >= 0 {
		m.pipeline.WithLabelValues(stage).Observe(elapsed.Seconds())
	}
}

func (m *Metrics) SetKafkaSetup(state float64)     { m.kafkaSetup.Set(state) }
func (m *Metrics) IncCommandTimeout(reason string) { m.commandTimeouts.WithLabelValues(reason).Inc() }
func (m *Metrics) ObserveFirstResult(status, timing string, latency time.Duration) {
	m.firstResults.WithLabelValues(status, timing).Inc()
	m.commandLatency.Observe(max(0, latency.Seconds()))
}

func (m *Metrics) IncOTANotificationFailure() { m.otaNotificationFailures.Inc() }

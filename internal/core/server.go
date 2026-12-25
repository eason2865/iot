package core

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/go-kratos/kratos/v3"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"iot/internal/bootstrap"
	commandapp "iot/internal/command/application"
	"iot/internal/httpkit"
	"iot/internal/infrastructure/rpctls"
	"iot/internal/insights"
	"iot/internal/instrument"
	"iot/internal/kafkaclient"
	"iot/internal/observability"
	"iot/internal/ota"
	"iot/internal/pipeline"
	"iot/internal/runtimeconfig"
	"iot/internal/telemetry/tdengine"
	corev1 "iot/proto/core/v1"
)

const auxShutdownTimeout = 2 * time.Second

func Run() error {
	if err := kafkaclient.Validate(); err != nil {
		return err
	}
	observability.ConfigureStdLogger("iot-core")
	observability.StartTracing("iot-core")
	defer observability.StopTracing()
	metrics := instrument.NewMetrics()

	// Background workers, not request handlers, are tied to SIGINT/SIGTERM so
	// they stop between iterations instead of mid-cycle.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := bootstrap.OpenStore(5 * time.Minute)
	if err != nil {
		return err
	}
	defer store.Close()
	if dsn := os.Getenv("TDENGINE_READ_DSN"); dsn != "" {
		history, err := tdengine.Open(tdengine.Config{DSN: dsn, Database: os.Getenv("TDENGINE_DATABASE"), Table: os.Getenv("TDENGINE_TABLE")}, nil)
		if err != nil {
			return err
		}
		defer history.Close()
		store.AttachHistory(history)
	}
	store.AttachMetrics(metrics)
	go store.MonitorBacklog(ctx)
	publisher, err := pipeline.NewPendingKafkaPublisher(bootstrap.KafkaPublisherConfig(), metrics)
	if err != nil {
		return err
	}
	if publisher == nil {
		return errors.New("Kafka broker configuration is required")
	}
	defer publisher.Close()

	providers, err := insights.LoadProviders()
	if err != nil {
		return err
	}
	otaService, err := ota.New(store.OTA(), os.Getenv("OTA_SIGNING_KEYS"), store.AuthenticateDeviceContext, store.NotifyOTA)
	if err != nil {
		return err
	}
	go otaService.Run(ctx)
	server, err := newRPCServer(metrics)
	if err != nil {
		return err
	}
	corev1.RegisterOTAServiceServer(server, otaService)
	corev1.RegisterCoreServiceServer(server, NewService(StorePorts(store), publisher))
	corev1.RegisterDeviceAccessServiceServer(server, NewDeviceAccessService(store))
	corev1.RegisterFleetServiceServer(server, NewFleetService(store))
	corev1.RegisterInsightServiceServer(server, insights.New(store, providers))

	// The auxiliary HTTP endpoints are bound here, before the gRPC server starts
	// serving, so that a port conflict fails startup instead of leaving the
	// endpoint silently down. That matters most for the MQTT authentication
	// callback: it is fail-closed, so an unreachable one rejects every device
	// while the pod still reports Ready.
	path := runtimeconfig.EnvOrDefault("IOT_CORE_PROMETHEUS_PATH", "/metrics")
	if !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "{} \t\n") || path == "/readyz" || path == "/healthz" {
		return errors.New("invalid or reserved IOT_CORE_PROMETHEUS_PATH")
	}
	auxServers := make([]*auxHTTPServer, 0, 2)
	mqttAuth, err := newAuxHTTPServer(
		"mqtt-auth",
		runtimeconfig.EnvOrDefault("IOT_CORE_MQTT_AUTH_LISTEN", ":9090"),
		mqttAuthMux(
			store,
			runtimeconfig.EnvOrDefault("EMQX_INTERNAL_PASSWORD", ""),
			runtimeconfig.EnvOrDefault("IOT_CORE_MQTT_AUTH_TOKEN", ""),
		),
	)
	if err != nil {
		return err
	}
	auxServers = append(auxServers, mqttAuth)
	metricsServer, err := newAuxHTTPServer(
		"metrics",
		fmt.Sprintf("%s:%d", iotCorePrometheusHost(), iotCorePrometheusPort()),
		metricsMux(metrics, path, store.PingContext),
	)
	if err != nil {
		closeAuxServers(auxServers)
		return err
	}
	auxServers = append(auxServers, metricsServer)

	for _, aux := range auxServers {
		go aux.Serve()
	}
	// Drain the auxiliary endpoints on the same signal that stops the dispatcher:
	// in-flight scrapes and auth callbacks finish, and the listeners close, rather
	// than the process dying with connections half-served.
	auxDrained := make(chan struct{})
	go func() {
		defer close(auxDrained)
		<-ctx.Done()
		shutdownAuxServers(auxServers)
	}()

	// Reads and device authentication can serve as soon as PostgreSQL is ready.
	// Start claiming commands only after Kafka confirms the required topic policy.
	dispatchDone := make(chan struct{})
	go func() {
		defer close(dispatchDone)
		dispatcher := commandapp.NewDispatcher(store, publisher, store.CommandAckTimeout())
		dispatcher.Wake = store.CommandWakeups()
		dispatcher.Run(ctx, func(ctx context.Context) error { return pipeline.PrepareKafka(ctx, metrics, publisher.Prepare) })
	}()
	defer func() { stop(); <-dispatchDone }()
	err = kratos.New(kratos.Name("iot-core"), kratos.Server(server), kratos.StopTimeout(10*time.Second)).Run()
	stop()
	<-auxDrained
	return err
}

// auxHTTPServer is one of iot-core's auxiliary HTTP endpoints: the EMQX
// authentication callback and the metrics endpoint. Both are plain HTTP servers
// created through newAuxHTTPServer so they can be bound up front and shut down
// with the process.
type auxHTTPServer struct {
	name     string
	listener net.Listener
	server   *http.Server
}

func newAuxHTTPServer(name, addr string, handler http.Handler) (*auxHTTPServer, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("bind iot-core %s listener on %s: %w", name, addr, err)
	}
	return &auxHTTPServer{
		name:     name,
		listener: listener,
		server: &http.Server{
			Handler: handler,
			// The MQTT auth endpoint is reachable from the emqx namespace, so a
			// client that opens a connection and stalls must not pin it.
			ReadHeaderTimeout: 5 * time.Second,
		},
	}, nil
}

// Serve blocks until the server stops. ErrServerClosed is the expected shutdown
// path, not a failure.
func (a *auxHTTPServer) Serve() {
	log.Printf("starting iot-core %s server at %s", a.name, a.listener.Addr())
	if err := a.server.Serve(a.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Printf("iot-core %s server stopped: %v", a.name, err)
	}
}

func shutdownAuxServers(servers []*auxHTTPServer) {
	ctx, cancel := context.WithTimeout(context.Background(), auxShutdownTimeout)
	defer cancel()
	for _, aux := range servers {
		if err := aux.server.Shutdown(ctx); err != nil {
			log.Printf("iot-core %s server shutdown: %v", aux.name, err)
			continue
		}
		log.Printf("iot-core %s server stopped gracefully", aux.name)
	}
}

// closeAuxServers releases listeners bound before a later startup step failed.
func closeAuxServers(servers []*auxHTTPServer) {
	for _, aux := range servers {
		_ = aux.listener.Close()
	}
}

func metricsMux(metrics *instrument.Metrics, path string, ping func(context.Context) error) http.Handler {
	// Kafka and TDengine outages must not remove Core from service discovery.
	return httpkit.New(httpkit.Config{
		ServiceName: "iot-core", Metrics: metrics, MetricsPath: path, PingStore: ping,
	}).Router()
}

func mqttAuthMux(authenticator httpkit.DeviceAuthenticator, internalPassword, callbackToken string) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/internal/mqtt/authenticate", httpkit.MQTTAuthenticationHandler(authenticator, internalPassword, callbackToken))
	return mux
}

func newRPCServer(metrics *instrument.Metrics) (*kgrpc.Server, error) {
	creds, err := rpctls.ServerCredentials()
	if err != nil {
		return nil, err
	}
	tracing := otelgrpc.NewServerHandler(otelgrpc.WithPropagators(propagation.TraceContext{}))
	opts := []grpc.ServerOption{grpc.StatsHandler(tracing)}
	if creds != nil {
		opts = append(opts, grpc.Creds(creds))
	}
	return kgrpc.NewServer(
		kgrpc.Address(rpcListenOn()),
		kgrpc.Timeout(0),
		kgrpc.DisableReflection(),
		kgrpc.CustomHealth(),
		kgrpc.Options(opts...),
		kgrpc.UnaryInterceptor(coreBoundary, observability.UnaryServerRequestIDInterceptor(), metrics.UnaryServerInterceptor()),
		// All Core methods are unary. Block framework-provided admin streams.
		kgrpc.StreamInterceptor(func(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
			return status.Error(codes.Unimplemented, "unknown service")
		}),
	), nil
}

// Kratos registers auxiliary admin services. Only publish the Core contract.
func coreBoundary(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (out any, err error) {
	if !strings.HasPrefix(info.FullMethod, "/core.v1.") {
		return nil, status.Error(codes.Unimplemented, "unknown service")
	}
	defer func() {
		if recover() != nil {
			log.Printf("panic handling RPC %s", info.FullMethod)
			err = status.Error(codes.Internal, "internal server error")
		}
	}()
	return next(ctx, req)
}

func rpcListenOn() string {
	// LISTEN_ADDR is deliberately NOT a fallback here: it is the generic HTTP
	// listen variable shared by demo/management-api, so honouring it could
	// point the gRPC listener at another process's port.
	if addr := os.Getenv("IOT_CORE_LISTEN_ON"); addr != "" {
		return addr
	}
	return ":9001"
}

func iotCorePrometheusHost() string {
	return runtimeconfig.EnvOrDefault("IOT_CORE_PROMETHEUS_HOST", "0.0.0.0")
}

func iotCorePrometheusPort() int {
	return runtimeconfig.Int("IOT_CORE_PROMETHEUS_PORT", 9101)
}

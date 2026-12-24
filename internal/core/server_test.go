package core

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/channelz/grpc_channelz_v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"iot/internal/instrument"
	corev1 "iot/proto/core/v1"
)

func TestCoreBoundary(t *testing.T) {
	n := 0
	for _, desc := range []*grpc.ServiceDesc{&corev1.CoreService_ServiceDesc, &corev1.FleetService_ServiceDesc, &corev1.DeviceAccessService_ServiceDesc, &corev1.InsightService_ServiceDesc, &corev1.OTAService_ServiceDesc} {
		for _, m := range desc.Methods {
			info := &grpc.UnaryServerInfo{FullMethod: "/" + desc.ServiceName + "/" + m.MethodName}
			_, err := coreBoundary(t.Context(), nil, info, func(context.Context, any) (any, error) { n++; return nil, nil })
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if n != 54 {
		t.Fatalf("RPC count %d", n)
	}
	_, err := coreBoundary(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/grpc.channelz.v1.Channelz/GetServers"}, nil)
	if status.Code(err) != codes.Unimplemented {
		t.Fatal(err)
	}
}

func TestRPCStatsNeverLogRequestContent(t *testing.T) {
	var logs strings.Builder
	old := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(old)
	_, err := coreBoundary(t.Context(), "sensitive", &grpc.UnaryServerInfo{FullMethod: corev1.CoreService_CreateDevice_FullMethodName}, func(_ context.Context, in any) (any, error) { panic(in) })
	if status.Code(err) != codes.Internal || strings.Contains(logs.String()+err.Error(), "sensitive") {
		t.Fatalf("unsafe panic handling: %v", err)
	}
}

// TestNewAuxHTTPServerFailsOnPortConflict pins the startup property that replaced
// a fire-and-forget goroutine: the auxiliary endpoints are bound before the
// service claims to be serving. If the MQTT authentication callback cannot bind,
// fail-closed authentication rejects every device, so the process must not come
// up looking healthy.
func TestNewAuxHTTPServerFailsOnPortConflict(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer taken.Close()

	_, err = newAuxHTTPServer("mqtt-auth", taken.Addr().String(), mqttAuthMux(nil, "internal", "token"))
	if err == nil {
		t.Fatal("newAuxHTTPServer() on a taken port returned nil error")
	}
	if !strings.Contains(err.Error(), "mqtt-auth") || !strings.Contains(err.Error(), taken.Addr().String()) {
		t.Fatalf("error should name the endpoint and address, got %v", err)
	}
}

// TestAuxHTTPServerShutdownDrainsInflightRequests is the graceful part: a request
// already being served must complete, and only then may the listener close.
func TestAuxHTTPServerShutdownDrainsInflightRequests(t *testing.T) {
	started := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		close(started)
		time.Sleep(250 * time.Millisecond)
		_, _ = w.Write([]byte("drained"))
	})

	aux, err := newAuxHTTPServer("metrics", "127.0.0.1:0", mux)
	if err != nil {
		t.Fatalf("newAuxHTTPServer: %v", err)
	}
	go aux.Serve()
	addr := aux.listener.Addr().String()

	type result struct {
		body string
		err  error
	}
	done := make(chan result, 1)
	go func() {
		resp, err := http.Get("http://" + addr + "/slow")
		if err != nil {
			done <- result{err: err}
			return
		}
		defer resp.Body.Close()
		body, readErr := io.ReadAll(resp.Body)
		done <- result{body: string(body), err: readErr}
	}()

	// Shut down while the request is in flight: Shutdown waits for it.
	<-started
	shutdownAuxServers([]*auxHTTPServer{aux})

	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("in-flight request failed during shutdown: %v", got.err)
		}
		if got.body != "drained" {
			t.Fatalf("in-flight response body = %q, want %q", got.body, "drained")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request never completed")
	}
}

// TestShutdownAuxServersReleasesListeners checks the other half: after a graceful
// shutdown the port is free, so a restart is not blocked by a lingering listener.
func TestShutdownAuxServersReleasesListeners(t *testing.T) {
	aux, err := newAuxHTTPServer("metrics", "127.0.0.1:0", metricsMux(instrument.NewMetrics(), "/metrics", nil))
	if err != nil {
		t.Fatalf("newAuxHTTPServer: %v", err)
	}
	addr := aux.listener.Addr().String()
	go aux.Serve()

	// The endpoint really serves before we take it away.
	resp, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatalf("http.Get before shutdown: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	shutdownAuxServers([]*auxHTTPServer{aux})

	reused, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listener was not released after shutdown: %v", err)
	}
	_ = reused.Close()
}

// TestCloseAuxServersReleasesListeners covers the failed-startup path: a listener
// bound before a later step failed must not be leaked.
func TestCloseAuxServersReleasesListeners(t *testing.T) {
	aux, err := newAuxHTTPServer("mqtt-auth", "127.0.0.1:0", mqttAuthMux(nil, "internal", "token"))
	if err != nil {
		t.Fatalf("newAuxHTTPServer: %v", err)
	}
	addr := aux.listener.Addr().String()

	closeAuxServers([]*auxHTTPServer{aux})

	reused, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listener was not released: %v", err)
	}
	_ = reused.Close()
}

// TestAuxMuxRoutes pins the paths the two auxiliary servers expose, since the
// handlers are now built by helpers rather than inline.
func TestAuxMuxRoutes(t *testing.T) {
	authMux := mqttAuthMux(nil, "internal-password", "callback-token")
	rec := httptest.NewRecorder()
	// A GET must be rejected by the handler as method not allowed, which proves
	// the route is wired (an unwired path answers 404).
	authMux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/internal/mqtt/authenticate", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("auth route status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}

	up := true
	mux := metricsMux(instrument.NewMetrics(), "/custom", func(ctx context.Context) error {
		if !up {
			return fmt.Errorf("offline")
		}
		return nil
	})
	for _, tc := range []struct {
		path   string
		online bool
		want   int
	}{
		{"/custom", true, 200}, {"/readyz", true, 200}, {"/readyz", false, 503}, {"/healthz", false, 200}, {"/readyz", true, 200},
	} {
		up = tc.online
		rec = httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if rec.Code != tc.want {
			t.Fatal(tc, rec.Code)
		}
	}
}

func TestFailedRuntimeStartupClosesPostgres(t *testing.T) {
	dsn := os.Getenv("IOT_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOT_POSTGRES_TEST_DSN")
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("startup_cleanup_%d", time.Now().UnixNano())
	q := u.Query()
	q.Set("application_name", name)
	u.RawQuery = q.Encode()
	t.Setenv("POSTGRES_DSN", u.String())
	t.Setenv("POSTGRES_AUTO_MIGRATE", "false")
	t.Setenv("OTEL_DISABLED", "true")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:1")
	t.Setenv("KAFKA_TOPIC_REPLICATION_FACTOR", "1")
	t.Setenv("KAFKA_TOPIC_MIN_INSYNC_REPLICAS", "2")
	if err = Run(); err == nil {
		t.Fatal("runtime started with invalid durability")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err = db.QueryRow(`SELECT count(*) FROM pg_stat_activity WHERE application_name=$1`, name).Scan(&n); err != nil || n != 0 {
		t.Fatalf("startup leaked %d database connections: %v", n, err)
	}
}

type networkCore struct {
	corev1.UnimplementedCoreServiceServer
}

func (networkCore) ListTenants(context.Context, *corev1.ListTenantsRequest) (*corev1.ListTenantsResponse, error) {
	return &corev1.ListTenantsResponse{}, nil
}

func TestCoreNetworkBoundary(t *testing.T) {
	t.Setenv("IOT_CORE_LISTEN_ON", "127.0.0.1:0")
	for _, key := range []string{"CA", "CERT", "KEY", "SERVER_NAME"} {
		t.Setenv("IOT_CORE_TLS_"+key, "")
	}
	server, err := newRPCServer(instrument.NewMetrics())
	if err != nil {
		t.Fatal(err)
	}
	corev1.RegisterCoreServiceServer(server, networkCore{})
	endpoint, err := server.Endpoint()
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- server.Start(t.Context()) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := server.Stop(ctx); err != nil {
			t.Error(err)
		}
		select {
		case err := <-stopped:
			if err != nil {
				t.Error(err)
			}
		case <-ctx.Done():
			t.Error("server still running")
		}
	}()
	conn, err := grpc.NewClient(endpoint.Host, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := corev1.NewCoreServiceClient(conn).ListTenants(ctx, &corev1.ListTenantsRequest{}); err != nil {
		t.Fatal(err)
	}
	_, err = grpc_channelz_v1.NewChannelzClient(conn).GetServers(ctx, &grpc_channelz_v1.GetServersRequest{})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("channelz accessible: %v", err)
	}
}

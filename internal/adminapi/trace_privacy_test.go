package adminapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"

	"iot/internal/observability"
	"iot/internal/platform"
	corev1 "iot/proto/core/v1"
)

type cursorProbe struct {
	corev1.CoreServiceClient
	t *testing.T
}

func (p cursorProbe) ListTenants(_ context.Context, req *corev1.ListTenantsRequest, _ ...grpc.CallOption) (*corev1.ListTenantsResponse, error) {
	if req.GetCursor() != "fictional-query-secret" {
		p.t.Error("tracing changed the request cursor")
	}
	return &corev1.ListTenantsResponse{}, nil
}

func boundManagementHandler(t *testing.T) http.Handler {
	t.Helper()
	return managementServer((&Server{rpc: cursorProbe{t: t}}).managementHandler(platform.BearerTokenMiddlewareWithTenants("fictional-admin-token", nil, nil)))
}

func TestManagementTracingNeverExportsRawURLSecrets(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.log")
	t.Setenv("OTEL_DISABLED", "false")
	t.Setenv("OTEL_BATCHER", "file")
	t.Setenv("OTEL_ENDPOINT", path)
	t.Setenv("OTEL_SAMPLER", "1")
	old := otel.GetTracerProvider()
	defer otel.SetTracerProvider(old)
	observability.StartTracing("management-api")
	defer observability.StopTracing()
	h := boundManagementHandler(t)
	for _, route := range []string{"/api/v1/tenants", "/unknown/fictional-path-secret"} {
		for _, authorized := range []bool{false, true} {
			r := httptest.NewRequest("GET", route+"?cursor=fictional-query-secret", nil)
			r.Header.Set("Cookie", "fictional-cookie-secret")
			r.Header.Set("X-Query-Token", "fictional-query-token")
			r.Header.Set("User-Agent", "fictional-agent-secret")
			if authorized {
				r.Header.Set("Authorization", "Bearer fictional-admin-token")
			}
			response := httptest.NewRecorder()
			h.ServeHTTP(response, r)
			want := 401
			if authorized {
				want = 200
			}
			if strings.HasPrefix(route, "/unknown/") {
				want = 404
			}
			if response.Code != want {
				t.Fatalf("HTTP %d want %d", response.Code, want)
			}
		}
	}
	provider := otel.GetTracerProvider().(*sdktrace.TracerProvider)
	if err := provider.ForceFlush(t.Context()); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) == 0 {
		t.Fatal("business tracing was disabled")
	}
	for _, secret := range []string{"fictional-query-secret", "fictional-query-token", "fictional-path-secret", "fictional-cookie-secret", "fictional-agent-secret", "fictional-admin-token"} {
		if strings.Contains(string(raw), secret) {
			t.Errorf("trace exported %s", secret)
		}
	}
}

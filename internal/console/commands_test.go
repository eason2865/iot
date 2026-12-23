package console

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "iot/proto/core/v1"
)

type unavailableCommandCore struct{ pb.CoreServiceClient }

func (unavailableCommandCore) CreateCommand(context.Context, *pb.CreateCommandRequest, ...grpc.CallOption) (*pb.CreateCommandResponse, error) {
	return nil, status.Error(codes.Unavailable, "core offline")
}

func TestCommandRouteLogsUpstreamFailure(t *testing.T) {
	routes, err := Wrap(http.NewServeMux(), "", "", nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	g := routes.(*gateway)
	g.core = unavailableCommandCore{}
	actor := person{account: account{Access: Access{Tenants: map[string]Grant{"site": {Write: true}}}}}
	req := httptest.NewRequest("POST", "/console/api/tenants/site/devices/meter/commands", strings.NewReader(`{"payload":{"value":"private-test-value"}}`))
	req.Header.Set("Idempotency-Key", "private-test-key")
	req.Header.Set("X-Request-Id", "submit-test")
	out := httptest.NewRecorder()
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	defer slog.SetDefault(old)
	g.mux.ServeHTTP(out, req.WithContext(context.WithValue(req.Context(), personKey{}, actor)))
	if out.Code != http.StatusBadGateway || !strings.Contains(out.Body.String(), "core offline") {
		t.Fatalf("unexpected response: %d %s", out.Code, out.Body)
	}
	var entry struct {
		Method, Route, RequestID string
		Status                   int
		DurationMs               *int64
	}
	if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
		t.Fatalf("expected one structured access record: %v", err)
	}
	if entry.Method != "POST" || entry.Route != "/api/v1/tenants/{tenantId}/devices/{deviceId}/commands" || entry.Status != out.Code || entry.RequestID != "submit-test" || entry.DurationMs == nil || *entry.DurationMs < 0 {
		t.Fatalf("unexpected access record: %+v", entry)
	}
	if strings.Contains(logs.String(), "private-test-") {
		t.Fatal("request data in access log")
	}
}

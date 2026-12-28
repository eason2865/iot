package console

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	pb "iot/proto/core/v1"
)

type delayedHistory struct{ pb.FleetServiceClient }

func (delayedHistory) GetFleetHistory(ctx context.Context, in *pb.GetFleetHistoryRequest, _ ...grpc.CallOption) (*pb.GetFleetHistoryResponse, error) {
	delay := 4 * time.Second
	if in.Metric == "timeout" {
		delay = 11 * time.Second
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(delay):
		return &pb.GetFleetHistoryResponse{Metric: &pb.FleetMetric{Key: in.Metric}}, nil
	}
}

func TestHistoryResponseDeadline(t *testing.T) {
	g := gateway{mux: http.NewServeMux(), fleet: delayedHistory{}}
	g.registerFleet()
	reader := person{account: account{Access: Access{Tenants: map[string]Grant{"factory": {}}}}}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), personKey{}, reader)))
	}))
	server.Config.WriteTimeout = 3300 * time.Millisecond
	server.Start()
	t.Cleanup(server.Close)
	client := server.Client()
	client.Timeout = 12 * time.Second
	for _, tc := range []struct {
		query, content string
		code           int
	}{
		{"soc", `"bucketMs":360000`, http.StatusOK},
		{"soc&format=csv", "timestamp_utc", http.StatusOK},
		{"timeout", "服务暂不可用", http.StatusServiceUnavailable},
		{"timeout&format=csv", "服务暂不可用", http.StatusServiceUnavailable},
	} {
		t.Run(tc.query, func(t *testing.T) {
			t.Parallel()
			res, err := client.Get(server.URL + "/console/api/tenants/factory/fleet/devices/d/history?from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z&metric=" + tc.query)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			if err != nil || res.StatusCode != tc.code || !strings.Contains(string(body), tc.content) {
				t.Fatalf("status=%d body=%s err=%v", res.StatusCode, body, err)
			}
		})
	}
}

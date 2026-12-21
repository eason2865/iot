package console

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zeromicro/go-zero/rest/router"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "iot/proto/core/v1"
)

// Use the generated clients so each request crosses the actual route wrappers.
type slowDeviceRPC struct{ grpc.ClientConnInterface }

func (slowDeviceRPC) Invoke(ctx context.Context, method string, in any, reply any, _ ...grpc.CallOption) error {
	if req, ok := in.(interface{ GetDeviceId() string }); ok && req.GetDeviceId() == "timeout" {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-time.After(6 * time.Second):
			return status.Error(codes.Internal, "missing request deadline")
		}
	}
	select {
	case <-time.After(4 * time.Second):
	case <-ctx.Done():
		return status.Error(codes.DeadlineExceeded, "timeout")
	}
	if out, ok := reply.(*pb.CreateCommandResponse); ok {
		out.Command = &pb.Command{Id: "created"}
	}
	return nil
}

func TestSlowManagementResponses(t *testing.T) {
	routes, err := Wrap(router.NewRouter(), "", "", nil, nil, slowDeviceRPC{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	g := routes.(*gateway)
	actor := person{account: account{Access: Access{Tenants: map[string]Grant{"site": {Write: true}}}}}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/console/") {
			g.mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), personKey{}, actor)))
			return
		}
		g.ServeHTTP(w, r)
	}))
	srv.Config.WriteTimeout = 3300 * time.Millisecond
	srv.Start()
	t.Cleanup(srv.Close)
	const device = "/device-api/v1/tenants/site/devices/d"
	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{"POST", "/console/api/tenants/site/devices/d/commands", 201},
		{"POST", "/console/api/tenants/site/devices/timeout/commands", 504},
		{"GET", device + "/access", 200},
		{"GET", "/device-api/v1/tenants/site/devices/timeout/access", 503},
		{"POST", device + "/telemetry/receipts", 200},
		{"POST", device + "/ota/poll", 200},
		{"POST", device + "/ota/jobs/j/report", 204},
	} {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()
			req, err := http.NewRequestWithContext(t.Context(), tc.method, srv.URL+tc.path, strings.NewReader("{}"))
			if err != nil {
				t.Fatal(err)
			}
			req.SetBasicAuth("site", "example-device-secret")
			req.Header.Set("Idempotency-Key", "single-attempt")
			res, err := srv.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			b, err := io.ReadAll(res.Body)
			if err != nil || res.StatusCode != tc.want || tc.want == 201 && !strings.Contains(string(b), "created") {
				t.Fatalf("status=%d body=%s err=%v", res.StatusCode, b, err)
			}
		})
	}
}

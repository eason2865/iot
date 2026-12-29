package console

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc"
	pb "iot/proto/core/v1"
)

type permissionRPC struct {
	grpc.ClientConnInterface
	calls int
}

func (c *permissionRPC) Invoke(_ context.Context, _ string, _ any, _ any, _ ...grpc.CallOption) error {
	c.calls++
	return nil
}

func TestTenantOperationBoundaries(t *testing.T) {
	rpc := &permissionRPC{}
	g := &gateway{mux: http.NewServeMux(), fleet: pb.NewFleetServiceClient(rpc), ota: pb.NewOTAServiceClient(rpc)}
	g.registerFleet()
	g.registerOTA()
	const job = "/ota/jobs/job1/control"
	const device = "/devices/d"
	for _, tc := range []struct {
		permission, method, path, body string
		status                         int
	}{
		{"device:site", "PATCH", device, `{"siteId":"east","revision":1}`, 204},
		{"device:site", "PATCH", device, `{"siteId":"east","lifecycle":"retired","revision":1}`, 403},
		{"device:rotate-secret", "PATCH", device, `{"revoke":true,"revision":1}`, 403},
		{"device:disable", "PATCH", device, `{"lifecycle":"active","revision":1}`, 403},
		{"device:retire", "PATCH", device, `{"lifecycle":"retired","revision":1}`, 204},
		{"alarm:rule:create", "POST", "/rules", `{"replacesId":"1"}`, 403},
		{"alarm:rule:update", "POST", "/rules", `{}`, 403},
		{"alarm:confirm", "POST", "/webhook-failures/4/retries", `{}`, 403},
		{"fleet:view", "GET", device + "/history?format=csv", "", 403},
		{"fleet:view", "GET", "/ota/jobs", "", 403},
		{"ota:view", "POST", "/ota/jobs", "{}", 403},
		{"ota:publish", "POST", job, `{"action":"cancel"}`, 403},
		{"ota:pause", "POST", job, `{"action":"pause"}`, 204},
		{"ota:pause", "POST", job, `{"action":"resume"}`, 403},
		{"ota:pause", "POST", job, `{"action":"cancel"}`, 403},
	} {
		actor := person{account: account{Access: Access{Tenants: map[string]Grant{"factory": {Permissions: []string{tc.permission}}}}}}
		r := httptest.NewRequest(tc.method, "/console/api/tenants/factory/fleet"+tc.path, strings.NewReader(tc.body))
		w := httptest.NewRecorder()
		rpc.calls = 0
		g.mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), personKey{}, actor)))
		if w.Code != tc.status || (tc.status == 403 && rpc.calls != 0) || (tc.status == 204 && rpc.calls != 1) {
			t.Errorf("%s %s %s got %d, calls %d: %s", tc.permission, tc.path, tc.body, w.Code, rpc.calls, w.Body.String())
		}
	}
}

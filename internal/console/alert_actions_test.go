package console

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	corev1 "iot/proto/core/v1"
)

type actionFleet struct {
	corev1.FleetServiceClient
	version, interval int64
}

func (f *actionFleet) GetFleetShadow(context.Context, *corev1.FleetDeviceRequest, ...grpc.CallOption) (*corev1.FleetShadow, error) {
	return &corev1.FleetShadow{Version: f.version, Desired: &corev1.FleetShadowSettings{ReportIntervalSeconds: &f.interval}}, nil
}
func (f *actionFleet) GetFleetDevice(context.Context, *corev1.FleetDeviceRequest, ...grpc.CallOption) (*corev1.FleetDevice, error) {
	return &corev1.FleetDevice{Lifecycle: "active"}, nil
}
func (f *actionFleet) SetDesiredFleetShadow(_ context.Context, req *corev1.SetDesiredFleetShadowRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	if req.GetVersion() != f.version {
		return nil, status.Error(codes.Aborted, "stale version")
	}
	f.version++
	f.interval = req.GetSettings().GetReportIntervalSeconds()
	return &emptypb.Empty{}, nil
}

type actionAccess struct {
	corev1.DeviceAccessServiceClient
	protocol string
}

func (a actionAccess) GetDeviceAccess(context.Context, *corev1.GetDeviceRequest, ...grpc.CallOption) (*corev1.DeviceAccess, error) {
	return &corev1.DeviceAccess{Protocol: a.protocol}, nil
}

func TestAlertConfirmationBoundary(t *testing.T) {
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte(`{"tool":{"name":"propose_report_interval","target":"meter","seconds":30}}`))
	}))
	defer agent.Close()
	fleet := &actionFleet{version: 2, interval: 60}
	g := gateway{client: agent.Client(), agent: agent.URL, fleet: fleet, access: actionAccess{protocol: "mqtt"}, config: config{SessionKey: strings.Repeat("x", 32)}}
	actor := person{name: "alice", account: account{Access: Access{PlatformAlerts: true, Tenants: map[string]Grant{"t": {Write: true}, "other": {Write: true}}}}}
	id := strings.Repeat("a", 64)
	call := func(h http.HandlerFunc, body, tenant, alert string, want int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest("POST", "/console/api/", strings.NewReader(body))
		r = r.WithContext(context.WithValue(r.Context(), personKey{}, actor))
		r.SetPathValue("tenant", tenant)
		r.SetPathValue("id", alert)
		w := httptest.NewRecorder()
		h(w, r)
		if w.Code != want {
			t.Fatalf("got %d want %d: %s", w.Code, want, w.Body)
		}
		return w
	}
	preview := func() string {
		w := call(g.alertConversation, "{}", "t", id, 200)
		var resp struct{ Preview struct{ Token string } }
		if json.Unmarshal(w.Body.Bytes(), &resp) != nil || resp.Preview.Token == "" {
			t.Fatal("missing confirmation")
		}
		return resp.Preview.Token
	}
	token := preview()
	body := `{"token":"` + token + `"}`
	if fleet.version != 2 {
		t.Fatal("preview changed desired configuration")
	}
	call(g.confirmAlertAction, `{"token":"`+token+`x"}`, "t", id, 403)
	call(g.confirmAlertAction, body, "t", strings.Repeat("b", 64), 403)
	call(g.confirmAlertAction, body, "other", id, 403)
	actor.name = "bob"
	call(g.confirmAlertAction, body, "t", id, 403)
	actor.name = "alice"
	actor.Tenants["t"] = Grant{}
	call(g.confirmAlertAction, body, "t", id, 403)
	call(g.alertConversation, "{}", "t", id, 403)
	actor.Tenants["t"] = Grant{Permissions: []string{"command:send"}}
	call(g.confirmAlertAction, body, "t", id, 403)
	call(g.alertConversation, "{}", "t", id, 403)
	actor.Tenants["t"] = Grant{Permissions: []string{"shadow:update"}}
	actor.PlatformAlerts = false
	call(g.confirmAlertAction, body, "t", id, 403)
	actor.PlatformAlerts = true
	if fleet.version != 2 {
		t.Fatal("unauthorized write")
	}
	// The confirmation is stateless and works on a second gateway sharing the session key.
	peer := g
	call(peer.confirmAlertAction, body, "t", id, 200)
	call(g.confirmAlertAction, body, "t", id, 409)
	if fleet.interval != 30 || fleet.version != 3 {
		t.Fatal("duplicate confirmation or wrong value")
	}
	fleet.interval = 60
	g.access = actionAccess{protocol: "modbus-tcp"}
	call(g.alertConversation, "{}", "t", id, 409)
	a := alertAction{ID: "expired", Actor: actor.name, Tenant: "t", Alert: id, Expires: time.Now().Add(-time.Minute).Unix()}
	call(g.confirmAlertAction, `{"token":"`+g.signAlertAction(a, actor)+`"}`, "t", id, 410)
}

func TestAlertDraftUsesAgentContract(t *testing.T) {
	id := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   int
	}{
		{"answer", 200, `{"answer":"checked","observed":true}`, 200},
		{"ambiguous", 200, `{"answer":"checked","tool":{"name":"read_command_status"}}`, 502},
		{"unknown field", 200, `{"answer":"checked","extra":1}`, 502},
		{"credential rejected", 401, "private reason", 502},
		{"question rejected", 422, "invalid question", 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/api/v1/alerts/"+id+"/messages" || r.Header.Get("Authorization") != "Bearer alert-only" {
					t.Error("wrong Agent request scope")
				}
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}))
			defer agent.Close()
			g := gateway{config: config{AlertToken: "alert-only"}, client: agent.Client(), agent: agent.URL}
			draft, code, err := g.askAlert(t.Context(), "zh-CN", id, strings.NewReader("{}"))
			if code != tc.want || (err == nil) != (code == 200) {
				t.Fatalf("status=%d err=%v", code, err)
			}
			if code == 200 && (!draft.Observed || draft.Answer != "checked") {
				t.Fatalf("unexpected draft: %+v", draft)
			}
			if tc.status == 401 && strings.Contains(err.Error(), tc.body) {
				t.Fatal("upstream credential rejection leaked")
			}
			if tc.status == 422 && err.Error() != tc.body {
				t.Fatalf("lost user-facing error: %v", err)
			}
		})
	}
}

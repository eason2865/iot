package console

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"iot/internal/instrument"
	pb "iot/proto/core/v1"
)

type consoleResources struct{ pb.CoreServiceClient }

func (consoleResources) CreateDevice(_ context.Context, req *pb.CreateDeviceRequest, _ ...grpc.CallOption) (*pb.Device, error) {
	return &pb.Device{TenantId: req.TenantId, DeviceId: req.DeviceId, ProductId: req.ProductId}, nil
}

func (consoleResources) ListDevices(ctx context.Context, req *pb.ListDevicesRequest, _ ...grpc.CallOption) (*pb.ListDevicesResponse, error) {
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > 3*time.Second || req.TenantId != "factory" || req.PageSize != 50 {
		return nil, status.Error(codes.InvalidArgument, "lost tenant, pagination or deadline")
	}
	return &pb.ListDevicesResponse{NextCursor: "next"}, nil
}

func (consoleResources) ListCommands(_ context.Context, req *pb.ListCommandsRequest, _ ...grpc.CallOption) (*pb.ListCommandsResponse, error) {
	if req.TenantId != "factory" || req.Status != "failed" || req.DeviceId != "meter" || req.PageSize != 3 {
		return nil, status.Error(codes.InvalidArgument, "lost command filter")
	}
	return &pb.ListCommandsResponse{}, nil
}

func TestStaticPlatformAlertsWithoutTenant(t *testing.T) {
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/alerts" {
			t.Error(r.URL.Path)
		}
		io.WriteString(w, `{"items":[]}`)
	}))
	defer agent.Close()
	key := strings.Repeat("x", 40)
	build := func(access Access) (http.Handler, error) {
		user := account{Email: "ops@example.org", Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(key))), Access: access}
		raw, _ := json.Marshal(config{SessionKey: strings.Repeat("s", 40), AlertToken: strings.Repeat("a", 32), Users: map[string]account{"ops": user}})
		return Wrap(http.NewServeMux(), string(raw), agent.URL, nil, nil, nil, instrument.NewMetrics())
	}
	if _, err := build(Access{}); err == nil {
		t.Fatal("enabled static user without grants was accepted")
	}
	h, err := build(Access{PlatformAlerts: true})
	if err != nil {
		t.Fatal(err)
	}
	g := h.(*gateway)
	cookie := loginCookie(serveLogin(g, "POST", "/console/api/session", fmt.Sprintf(`{"user":"ops","key":%q}`, key), nil), "iot_console")
	w := serveLogin(g, "GET", "/console/api/session", "", cookie)
	var session Access
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &session) != nil || session.Tenants == nil || len(session.Tenants) != 0 || !session.PlatformAlerts {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := serveLogin(g, "GET", "/console/api/alerts", "", cookie); w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestConsoleTenantSession(t *testing.T) {
	key := strings.Repeat("x", 48)
	cfg := config{SessionKey: strings.Repeat("s", 40), Users: map[string]account{"reader": {Email: "reader@example.org", Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(key))), Access: Access{Tenants: map[string]Grant{"factory": {}}}}}, Tenants: map[string]credential{"factory": {Management: "api-only"}}}
	cfg.Users["registrar"] = account{Email: "registrar@example.org", Digest: cfg.Users["reader"].Digest, Access: Access{Tenants: map[string]Grant{"factory": {RegisterDevices: true}}}}
	raw, _ := json.Marshal(cfg)
	metrics := instrument.NewMetrics()
	routes, err := Wrap(http.NewServeMux(), string(raw), "", map[string]string{"api-only": "factory"}, nil, nil, metrics)
	if err != nil {
		t.Fatal(err)
	}
	routes.(*gateway).core = consoleResources{}
	var cookie *http.Cookie
	call := func(method, path, body string, csrf bool, want int) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "https://iot.example/console/api/"+path, strings.NewReader(body))
		if csrf {
			r.Header.Set("X-Console-Request", "1")
		}
		if cookie != nil {
			r.AddCookie(cookie)
		}
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body.String())
		}
		return w
	}
	call("GET", "alerts", "", false, 401)
	call("GET", "session", "", false, 401)
	call("POST", "session", "{}", false, 403)
	call("POST", "session", `{"user":"reader","key":"invalid"}`, true, 401)
	login := call("POST", "session", fmt.Sprintf(`{"user":"reader","key":%q}`, key), true, 204)
	cookie = login.Result().Cookies()[0]
	if !cookie.Secure || !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode {
		t.Fatal("unsafe cookie")
	}
	profile := call("GET", "session", "", false, 200)
	if strings.Contains(profile.Body.String(), "api-only") {
		t.Fatal("credential returned to browser")
	}
	page := call("GET", "tenants/factory/devices", "", false, 200)
	if strings.TrimSpace(page.Body.String()) != `{"items":[],"nextCursor":"next"}` {
		t.Fatalf("unexpected page: %s", page.Body)
	}
	call("GET", "tenants/factory/commands?status=failed&deviceId=meter&pageSize=3", "", false, 200)
	call("GET", "tenants/factory/devices/meter/commands?status=failed&pageSize=3", "", false, 200)
	call("GET", "tenants/factory/devices/meter/commands?deviceId=other", "", false, 400)
	call("GET", "tenants/factory/devices?pageSize=3&pageSize=4", "", false, 400)
	call("GET", "tenants/factory/devices/meter%2Fstatus", "", false, 400)
	call("GET", "tenants/factory/devices?tenantId=other", "", false, 400)
	call("GET", "tenants/other/devices", "", false, 403)
	call("POST", "tenants/factory/devices/d/commands", "{}", true, 403)
	call("POST", "tenants/factory/commands/c/diagnoses", "{}", true, 403)
	call("GET", "monitoring", "", false, 403)
	call("POST", "tenants/factory/devices", "{}", true, 403)
	call("GET", "alerts", "", false, 403)
	call("POST", "tenants/factory/alerts/"+strings.Repeat("a", 64)+"/messages", "{}", true, 403)
	login = call("POST", "session", fmt.Sprintf(`{"user":"registrar","key":%q}`, key), true, 204)
	cookie = login.Result().Cookies()[0]
	call("POST", "tenants/factory/devices", `{"tenantId":"other","deviceId":"new-device"}`, true, 400)
	registered := call("POST", "tenants/factory/devices", `{"deviceId":"new-device","productId":"p","secret":"example-device-secret"}`, true, 201)
	if !strings.Contains(registered.Body.String(), `"tenantId":"factory"`) || strings.Contains(registered.Body.String(), "example-device-secret") {
		t.Fatalf("unexpected registration result: %s", registered.Body)
	}
	stats := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(stats, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(stats.Body.String(), `iot_devices_total{result="ok"} 1`) || !strings.Contains(stats.Body.String(), `route="/api/v1/tenants/{tenantId}/devices"`) {
		t.Fatal("missing registration counter or normalized route")
	}
	call("POST", "tenants/other/devices", "{}", true, 403)
	call("POST", "tenants/factory/devices/d/commands", "{}", true, 403)
	cookie.Value += "x"
	call("GET", "session", "", false, 401)
}

func TestAlertReplyOutlivesDefaultWriteDeadline(t *testing.T) {
	const response = `{"answer":"checked"}`
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		io.WriteString(w, response)
	}))
	defer agent.Close()
	h, err := Wrap(http.NewServeMux(), "", agent.URL, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	operator := person{account: account{Access: Access{PlatformAlerts: true, Tenants: map[string]Grant{"factory": {}}}}}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.(*gateway).mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), personKey{}, operator)))
	}))
	server.Config.WriteTimeout = 50 * time.Millisecond
	server.Start()
	defer server.Close()

	for _, path := range []string{"/console/api/monitoring", "/console/api/alerts", "/console/api/tenants/factory/alerts/" + strings.Repeat("a", 64) + "/messages"} {
		t.Run(path, func(t *testing.T) {
			var res *http.Response
			var err error
			if strings.HasSuffix(path, "/messages") {
				res, err = server.Client().Post(server.URL+path, "application/json", strings.NewReader("{}"))
			} else {
				res, err = server.Client().Get(server.URL + path)
			}

			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			if err != nil || res.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != response {
				t.Fatalf("unexpected response: %d %s (%v)", res.StatusCode, body, err)
			}
		})
	}
}

func TestStaticAgentCredentials(t *testing.T) {
	alert := strings.Repeat("a", 32)
	alarm := Grant{Permissions: []string{"alarm:analyze"}}
	diagnose := Grant{Permissions: []string{"command:diagnose"}}
	both := Grant{Diagnose: true}
	for _, tc := range []struct {
		grant           Grant
		operator, token string
		ok              bool
	}{
		{alarm, "", alert, true}, {alarm, "", "short", false}, {alarm, "tenant", "", false},
		{diagnose, "tenant", "", true}, {diagnose, "", alert, false},
		{both, "tenant", "", false}, {both, "", alert, false}, {both, "tenant", alert, true},
	} {
		cfg := config{AlertToken: tc.token, SessionKey: strings.Repeat("s", 40), Users: map[string]account{"a": {Email: "a@example.org", Digest: strings.Repeat("a", 64), Access: Access{Tenants: map[string]Grant{"t": tc.grant}}}}, Tenants: map[string]credential{"t": {Management: "api", Operator: tc.operator}}}
		raw, _ := json.Marshal(cfg)
		_, err := Wrap(http.NewServeMux(), string(raw), "http://agent", map[string]string{"api": "t"}, nil, nil, nil)
		if (err == nil) != tc.ok {
			t.Errorf("%+v operator=%t alert=%d: %v", tc.grant, tc.operator != "", len(tc.token), err)
		}
	}
}

package console

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/zeromicro/go-zero/rest/router"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestConsoleTenantSession(t *testing.T) {
	key := strings.Repeat("x", 48)
	cfg := config{SessionKey: strings.Repeat("s", 40), Users: map[string]account{"reader": {Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(key))), Access: Access{Tenants: map[string]Grant{"factory": {}}}}}, Tenants: map[string]credential{"factory": {Management: "api-only"}}}
	cfg.Users["registrar"] = account{Digest: cfg.Users["reader"].Digest, Access: Access{Tenants: map[string]Grant{"factory": {RegisterDevices: true}}}}
	raw, _ := json.Marshal(cfg)
	upstream := router.NewRouter()
	upstream.Handle("GET", "/api/v1/tenants/factory/devices", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer api-only" {
			t.Error("wrong credential")
		}
		w.WriteHeader(200)
	}))
	upstream.Handle("POST", "/api/v1/tenants/factory/devices", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer api-only" {
			t.Error("wrong registration credential")
		}
		w.WriteHeader(http.StatusCreated)
	}))
	upstream.Handle("GET", "/api/v1/tenants/factory/commands", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("status") != "failed" || r.Header.Get("Authorization") != "Bearer api-only" {
			t.Error("command filter or tenant credential lost")
		}
		w.WriteHeader(200)
	}))
	gateway, err := Wrap(upstream, string(raw), "", map[string]string{"api-only": "factory"}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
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
		gateway.ServeHTTP(w, r)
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
	call("GET", "tenants/factory/devices", "", false, 200)
	call("GET", "tenants/factory/commands?status=failed", "", false, 200)
	call("GET", "tenants/other/devices", "", false, 403)
	call("POST", "tenants/factory/devices/d/commands", "{}", true, 403)
	call("POST", "tenants/factory/commands/c/diagnoses", "{}", true, 403)
	call("GET", "monitoring", "", false, 403)
	call("POST", "tenants/factory/devices", "{}", true, 403)
	call("GET", "alerts", "", false, 403)
	call("POST", "tenants/factory/alerts/"+strings.Repeat("a", 64)+"/messages", "{}", true, 403)
	login = call("POST", "session", fmt.Sprintf(`{"user":"registrar","key":%q}`, key), true, 204)
	cookie = login.Result().Cookies()[0]
	call("POST", "tenants/factory/devices", `{"deviceId":"new-device","productId":"p","secret":"example-device-secret"}`, true, 201)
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
	h, err := Wrap(router.NewRouter(), "", agent.URL, nil, nil, nil, nil)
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

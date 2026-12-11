package adminapi

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/router"
	"google.golang.org/grpc"
	"iot/internal/console"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const consoleTestKey = "console-integration-personal-key-123456789"

func consoleTestServer(t *testing.T, agent string) http.Handler {
	t.Helper()
	cfg := fmt.Sprintf(`{"sessionKey":"local-test-signing-key-12345678901234","users":{"operator":{"keyHash":"%x","tenants":{"t":{"write":true,"diagnose":true}}}},"tenants":{"t":{"management":"tenant-t","operator":"diagnosis-only"}}}`, sha256.Sum256([]byte(consoleTestKey)))
	h, _, _ := contractServerWithFleetGateway(t, func(conn grpc.ClientConnInterface) *rest.Server {
		routes, err := console.Wrap(router.NewRouter(), cfg, agent, map[string]string{"tenant-t": "t"}, nil, conn, nil)
		if err != nil {
			t.Fatal(err)
		}
		return managementServer(routes)
	})
	contractRequest(t, h, "POST", "/api/v1/tenants", "admin", `{"id":"t","name":"Factory"}`, 201)
	contractRequest(t, h, "POST", "/api/v1/tenants/t/devices", "tenant-t", `{"deviceId":"sensor-17","productId":"meter","secret":"example-test-secret"}`, 201)
	return h
}
func TestConsoleCommandRetryAndDiagnosis(t *testing.T) {
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer diagnosis-only" || !strings.HasSuffix(r.URL.Path, "/diagnoses") {
			t.Error("wrong diagnosis request")
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"trace":{"state":"partial"}}`)
	}))
	defer agent.Close()
	h := consoleTestServer(t, agent.URL)
	var cookie *http.Cookie
	post := func(path, body string, want int) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", "/console/api/"+path, strings.NewReader(body))
		r.Header.Set("X-Console-Request", "1")
		r.Header.Set("Idempotency-Key", "same-click")
		if cookie != nil {
			r.AddCookie(cookie)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
		return w
	}
	cookie = post("session", fmt.Sprintf(`{"user":"operator","key":%q}`, consoleTestKey), 204).Result().Cookies()[0]
	var first string
	for i := 0; i < 2; i++ {
		w := post("tenants/t/devices/sensor-17/commands", `{"payload":{"test":1}}`, 201)
		var c struct{ ID string }
		if json.Unmarshal(w.Body.Bytes(), &c) != nil || c.ID == "" {
			t.Fatal("missing command")
		}
		if i == 1 && first != c.ID {
			t.Fatal("retry created a second command")
		}
		first = c.ID
	}
	post("tenants/t/commands/"+first+"/diagnoses", "{}", 200)
}

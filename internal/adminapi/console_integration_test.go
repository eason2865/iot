package adminapi

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"iot/internal/console"
)

const consoleTestKey = "console-integration-personal-key-123456789"

func consoleTestServer(t *testing.T, agent string) (http.Handler, *sql.DB, string) {
	t.Helper()
	permissions := `["command:send"]`
	if agent != "" {
		permissions = `["command:send","command:diagnose"]`
	}
	cfg := fmt.Sprintf(`{"sessionKey":"local-test-signing-key-12345678901234","users":{"operator":{"email":"operator@example.org","keyHash":"%x","tenants":{"t":{"permissions":%s}}}},"tenants":{"t":{"management":"tenant-t","operator":"diagnosis-only"}}}`, sha256.Sum256([]byte(consoleTestKey)), permissions)
	h, db, schema := contractServerWithFleetGateway(t, func(conn grpc.ClientConnInterface, h http.Handler) http.Handler {
		routes, err := console.Wrap(h, cfg, agent, map[string]string{"tenant-t": "t"}, nil, conn, nil)
		if err != nil {
			t.Fatal(err)
		}
		return routes
	})
	contractRequest(t, h, "POST", "/api/v1/tenants", "admin", `{"id":"t","name":"Factory"}`, 201)
	contractRequest(t, h, "POST", "/api/v1/tenants/t/devices", "tenant-t", `{"deviceId":"sensor-17","productId":"meter","secret":"example-test-secret"}`, 201)
	return h, db, schema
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
	h, _, _ := consoleTestServer(t, agent.URL)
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
	post("tenants/t/devices/sensor-17/commands", `{"payload":{"value":1,"value":2}}`, 400)
	var first string
	for i := 0; i < 2; i++ {
		w := post("tenants/t/devices/sensor-17/commands", `{"payload":{"value":9007199254740993}}`, 201)
		if !strings.Contains(w.Body.String(), "9007199254740993") {
			t.Fatalf("command was rounded: %s", w.Body)
		}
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
	for _, suffix := range []string{
		"/devices", "/devices/sensor-17", "/devices/sensor-17/status",
		"/devices/sensor-17/telemetry?pageSize=5", "/devices/sensor-17/commands",
		"/commands?deviceId=sensor-17", "/commands/" + first,
	} {
		t.Run(suffix, func(t *testing.T) {
			bearer := httptest.NewRequest(http.MethodGet, "/api/v1/tenants/t"+suffix, nil)
			bearer.Header.Set("Authorization", "Bearer tenant-t")
			session := httptest.NewRequest(http.MethodGet, "/console/api/tenants/t"+suffix, nil)
			session.AddCookie(cookie)
			want, got := httptest.NewRecorder(), httptest.NewRecorder()
			h.ServeHTTP(want, bearer)
			h.ServeHTTP(got, session)
			if want.Code != 200 || got.Code != want.Code || got.Body.String() != want.Body.String() {
				t.Fatalf("bearer=%d %s session=%d %s", want.Code, want.Body, got.Code, got.Body)
			}
		})
	}
}

func TestSlowConsoleCommandLookup(t *testing.T) {
	h, db, schema := consoleTestServer(t, "")
	if _, err := db.Exec(fmt.Sprintf(`CREATE FUNCTION %[1]s.slow_create() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN PERFORM pg_sleep(4); RETURN NEW; END $$;
 CREATE TRIGGER delay_command AFTER INSERT ON %[1]s.commands FOR EACH ROW EXECUTE FUNCTION %[1]s.slow_create()`, schema)); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(h)
	srv.Config.WriteTimeout = 3300 * time.Millisecond
	srv.Start()
	defer srv.Close()
	var session *http.Cookie
	request := func(method, path, key, body string, want int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+"/console/api/"+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Console-Request", "1")
		if session != nil {
			req.AddCookie(session)
		}
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s %s: got %d want %d", method, path, resp.StatusCode, want)
		}
		if path == "session" {
			session = resp.Cookies()[0]
			return ""
		}
		if want >= 400 {
			return ""
		}
		var result struct{ ID string }
		if err := json.NewDecoder(resp.Body).Decode(&result); err != nil || result.ID == "" {
			t.Fatalf("missing command ID: %v", err)
		}
		return result.ID
	}
	request("POST", "session", "", fmt.Sprintf(`{"user":"operator","key":%q}`, consoleTestKey), 204)
	const base = "tenants/t/devices/sensor-17/"
	const body = `{"payload":{"sample":30}}`
	first := request("POST", base+"commands", "slow", body, 201)
	request("GET", base+"command-request", "", "", 400)
	request("GET", base+"command-request", "unknown", "", 404)
	request("GET", "tenants/t/devices/other/command-request", "slow", "", 404)
	request("GET", "tenants/other/devices/sensor-17/command-request", "slow", "", 403)
	if request("GET", base+"command-request", "slow", "", 200) != first || request("POST", base+"commands", "slow", body, 201) != first {
		t.Fatal("lookup or retry changed the command")
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM " + schema + ".commands").Scan(&n); err != nil || n != 1 {
		t.Fatalf("commands=%d err=%v", n, err)
	}
}

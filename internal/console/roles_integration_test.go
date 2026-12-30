package console

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestTenantRoleAuthorization(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	a, b := oidcGateway(t, "", testOrigin, db), oidcGateway(t, "", testOrigin, db)
	b.core = testCommandClient{}
	call := func(g *gateway, cookie *http.Cookie, method, path, body string, code int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, testOrigin+"/console/api/"+path, strings.NewReader(body))
		r.Header.Set("X-Console-Request", "1")
		r.Header.Set("Idempotency-Key", "role-request")
		if cookie != nil {
			r.AddCookie(cookie)
		}
		w := httptest.NewRecorder()
		g.ServeHTTP(w, r)
		if w.Code != code {
			t.Fatalf("%s %s: got %d want %d: %s", method, path, w.Code, code, w.Body.String())
		}
		return w
	}
	login := func(user, key string) *http.Cookie {
		t.Helper()
		return loginCookie(call(b, nil, "POST", "session", fmt.Sprintf(`{"user":%q,"key":%q}`, user, key), 204), "iot_console")
	}
	admin := login("reader", strings.Repeat("r", 40))
	readRole := func() tenantRole {
		t.Helper()
		w := call(b, admin, "GET", "accounts", "", 200)
		var out struct{ Roles []tenantRole }
		if json.Unmarshal(w.Body.Bytes(), &out) != nil || len(out.Roles) != 1 {
			t.Fatal(w.Body.String())
		}
		return out.Roles[0]
	}
	const role = `{"name":"dispatch","permissions":["command:send","command:view"]}`
	call(a, admin, "POST", "roles", `{"name":"bad","permissions":["manageUsers"]}`, 400)
	call(a, admin, "POST", "roles", role, 201)
	call(b, admin, "POST", "roles", role, 409)
	first := readRole()
	call(b, admin, "POST", "accounts", fmt.Sprintf(`{"username":"disabled","email":"disabled@example.org","key":%q,"access":{"disabled":true}}`, strings.Repeat("z", 40)), 201)
	key := strings.Repeat("x", 40)
	assign := func(name string, revision int64) string {
		return fmt.Sprintf(`{"username":%q,"email":%q,"key":%q,"roleRevisions":{"dispatch":%d},"access":{"tenants":{"factory":{"roles":["dispatch"],"permissions":["alarm:confirm"]}}}}`, name, name+"@example.org", key, revision)
	}
	call(a, admin, "POST", "accounts", assign("operator", first.Revision), 201)
	user := login("operator", key)
	for _, permissions := range []string{`["command:send","command:view"]`, `["command:view","command:send"]`} {
		call(a, admin, "PUT", "roles/dispatch", fmt.Sprintf(`{"name":"dispatch","revision":%d,"permissions":%s}`, first.Revision, permissions), 200)
		if got := readRole(); got.Revision != first.Revision {
			t.Fatalf("unchanged permissions advanced role revision from %d to %d", first.Revision, got.Revision)
		}
		call(b, user, "GET", "session", "", 200)
	}
	call(a, user, "POST", "roles", role, 403)
	call(a, user, "GET", "accounts", "", 403)
	const send = "tenants/factory/devices/d/commands"
	const body = `{"payload":{"cmd":"test"}}`
	call(b, user, "POST", send, body, 201)
	call(b, user, "POST", "tenants/other/devices/d/commands", body, 403)
	call(b, user, "POST", "tenants/factory/devices", "{}", 403)
	call(b, user, "GET", "tenants/factory/overview", "", 403)
	call(b, admin, "DELETE", "roles/dispatch", fmt.Sprintf(`{"name":"dispatch","revision":%d}`, first.Revision), 409)
	update := fmt.Sprintf(`{"name":"dispatch","revision":%d,"permissions":["device:create"]}`, first.Revision)
	call(b, admin, "PUT", "roles/dispatch", strings.Replace(update, "device:create", "command:diagnose", 1), 400)
	call(a, admin, "PUT", "roles/dispatch", update, 200)
	call(b, admin, "PUT", "roles/dispatch", update, 409)
	call(b, admin, "POST", "accounts", assign("stale", first.Revision), 409)
	call(b, user, "POST", send, body, 401)
	user = login("operator", key)
	call(b, user, "POST", send, body, 403)
	w := call(b, user, "GET", "session", "", 200)
	var s Access
	if json.Unmarshal(w.Body.Bytes(), &s) != nil || !s.Tenants["factory"].Can("device:create") || !s.Tenants["factory"].Can("alarm:confirm") || s.Tenants["factory"].Can("command:send") {
		t.Fatal(w.Body.String())
	}
	call(a, admin, "PUT", "accounts/operator", `{"revision":2,"access":{"tenants":{"factory":{"permissions":["command:view"]}}}}`, 200)
	last := readRole()
	call(b, admin, "DELETE", "roles/dispatch", fmt.Sprintf(`{"name":"dispatch","revision":%d}`, last.Revision), 200)
	call(a, admin, "POST", "roles", role, 201)
	call(b, admin, "POST", "accounts", assign("reused", first.Revision), 409)
	currentRole := readRole()
	manager := strings.Replace(assign("manager", currentRole.Revision), `"access":{`, `"access":{"manageUsers":true,`, 1)
	call(a, admin, "POST", "accounts", manager, 201)
	ownUpdate := fmt.Sprintf(`{"name":"dispatch","revision":%d,"permissions":["device:retire"]}`, currentRole.Revision)
	call(b, login("manager", key), "PUT", "roles/dispatch", ownUpdate, 403)
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM console_audit WHERE target='dispatch' AND action LIKE 'role.%' AND http_status<300 AND changes IS NOT NULL`).Scan(&count); err != nil || count != 6 {
		t.Fatal(count, err)
	}
}

func TestRetireObsoleteGrants(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	g := oidcGateway(t, "", testOrigin, db)
	admin := loginCookie(serveLogin(g, "POST", "/console/api/session", `{"user":"reader","key":"`+strings.Repeat("r", 40)+`"}`, nil), "iot_console")
	key := strings.Repeat("x", 40)
	g.Tenants["removed"] = credential{Management: "old"}
	for _, user := range []string{"blocked", "edited"} {
		body := fmt.Sprintf(`{"username":%q,"email":%q,"key":%q,"access":{"tenants":{"removed":{"write":true}}}}`, user, user+"@example.org", key)
		if w := serveLogin(g, "POST", "/console/api/accounts", body, admin); w.Code != 201 {
			t.Fatal(w.Code, w.Body)
		}
	}
	session := loginCookie(serveLogin(g, "POST", "/console/api/session", `{"user":"blocked","key":"`+key+`"}`, nil), "iot_console")
	if session == nil {
		t.Fatal("missing original session")
	}
	delete(g.Tenants, "removed")
	w := serveLogin(g, "GET", "/console/api/session", "", session)
	var access Access
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &access) != nil || access.Tenants == nil || access.hasGrant() {
		t.Fatalf("removed tenant session: %d %s", w.Code, w.Body)
	}
	if w := serveLogin(g, "GET", "/console/api/tenants/removed/overview", "", session); w.Code != 403 {
		t.Fatalf("access to removed tenant: HTTP %d", w.Code)
	}
	update := func(user, body string, code int) {
		t.Helper()
		if w := serveLogin(g, "PUT", "/console/api/accounts/"+user, body, admin); w.Code != code {
			t.Fatal(w.Code, w.Body)
		}
	}
	update("blocked", `{"revision":1,"access":{"disabled":true,"tenants":{"removed":{"write":true}}}}`, 200)
	if w := serveLogin(g, "GET", "/console/api/session", "", session); w.Code != 401 {
		t.Fatal("disabled session", w.Code)
	}
	update("edited", `{"revision":1,"access":{"tenants":{"removed":{}}}}`, 400)
	update("edited", `{"revision":1,"access":{"tenants":{"factory":{}}}}`, 200)
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM console_audit WHERE action='account.update' AND http_status=200 AND changes->'before'->'tenants' ? 'removed' AND NOT (changes->'after'->'tenants' ? 'removed')`).Scan(&n); err != nil || n != 2 {
		t.Fatal(n, err)
	}
}

func TestManagedAgentCredentials(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	g := oidcGateway(t, "", testOrigin, db)
	g.agent = "http://test-agent"
	g.Tenants["factory"] = credential{Management: "api-only", Operator: "command-only"}
	admin := loginCookie(serveLogin(g, "POST", "/console/api/session", `{"user":"reader","key":"`+strings.Repeat("r", 40)+`"}`, nil), "iot_console")
	call := func(method, path, body string, code int) {
		t.Helper()
		if w := serveLogin(g, method, "/console/api/"+path, body, admin); w.Code != code {
			t.Fatal(path, w.Code, w.Body)
		}
	}
	grant := func(user, permission string, code int) {
		t.Helper()
		call("POST", "accounts", fmt.Sprintf(`{"username":%q,"email":%q,"key":%q,"access":{"tenants":{"factory":{"permissions":[%q]}}}}`, user, user+"@example.org", strings.Repeat("x", 40), permission), code)
	}
	grant("cmd", "command:diagnose", 201)
	grant("alarms", "alarm:analyze", 400)
	call("POST", "roles", `{"name":"tech","permissions":["fleet:view"]}`, 201)
	var revision int64
	if err := db.QueryRow(`SELECT revision FROM console_roles WHERE name='tech'`).Scan(&revision); err != nil {
		t.Fatal(err)
	}
	call("POST", "accounts", fmt.Sprintf(`{"username":"ops","email":"ops@example.org","key":%q,"roleRevisions":{"tech":%d},"access":{"tenants":{"factory":{"roles":["tech"]}}}}`, strings.Repeat("x", 40), revision), 201)
	update := func(permission string, code int) {
		t.Helper()
		call("PUT", "roles/tech", fmt.Sprintf(`{"name":"tech","revision":%d,"permissions":[%q]}`, revision, permission), code)
	}
	update("alarm:analyze", 400)
	g.Tenants["factory"] = credential{Management: "api-only"}
	g.AlertToken = strings.Repeat("a", 32)
	grant("cmd2", "command:diagnose", 400)
	grant("alarms", "alarm:analyze", 201)
	update("command:diagnose", 400)
	update("alarm:analyze", 200)
	// Revocation remains available when credentials change. A disabled
	// account cannot be reactivated until unavailable grants are removed.
	call("PUT", "accounts/cmd", `{"revision":1,"access":{"disabled":true,"tenants":{"factory":{"permissions":["command:diagnose"]}}}}`, 200)
	call("PUT", "accounts/cmd", `{"revision":2,"access":{"tenants":{"factory":{"permissions":["command:diagnose"]}}}}`, 400)
	call("PUT", "accounts/cmd", `{"revision":2,"access":{"tenants":{"factory":{"permissions":["alarm:analyze"]}}}}`, 200)
	g.AlertToken = ""
	call("PUT", "accounts/ops", `{"revision":2,"access":{"disabled":true,"tenants":{"factory":{"roles":["tech"]}}}}`, 200)
	call("PUT", "accounts/ops", `{"revision":3,"access":{"disabled":true,"tenants":{"factory":{"permissions":["alarm:analyze"]}}}}`, 400)
}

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
	const role = `{"name":"dispatch","permissions":["command:send"]}`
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
	if err := db.QueryRow(`SELECT count(*) FROM console_audit WHERE target='dispatch' AND action LIKE 'role.%' AND http_status<300 AND changes IS NOT NULL`).Scan(&count); err != nil || count != 4 {
		t.Fatal(count, err)
	}
}

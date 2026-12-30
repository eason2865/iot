package console

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestOIDCDisabledAccount(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	g := oidcGateway(t, testIssuer(t, ""), testOrigin, db)
	callback, flow := authorize(t, g)
	cookie := loginCookie(serveLogin(g, "GET", callback, "", flow), "iot_console")
	if cookie == nil {
		t.Fatal("managed login failed")
	}
	if _, err := db.Exec(`UPDATE console_accounts SET access=jsonb_set(access,'{disabled}','true'::jsonb),revision=revision+1 WHERE username='reader'`); err != nil {
		t.Fatal(err)
	}
	if w := serveLogin(g, "GET", "/console/api/session", "", cookie); w.Code != 401 {
		t.Fatal("session still valid")
	}
	callback, flow = authorize(t, g)
	w := serveLogin(g, "GET", callback, "", flow)
	if w.Header().Get("Location") != "/console/?oidc=denied" || loginCookie(w, "iot_console") != nil {
		t.Fatal("disabled account admitted")
	}
}

func separateAdmin(c *config) {
	reader := c.Users["reader"]
	reader.Email = "admin@example.org"
	c.Users["reader"] = reader
}

func TestOIDCPlatformOnlyAccess(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	g := oidcGateway(t, testIssuer(t, ""), testOrigin, db, separateAdmin, func(c *config) {
		admin := c.Users["reader"]
		admin.Tenants = nil
		c.Users["reader"] = admin
	})
	const session = "/console/api/session"
	const accounts = "/console/api/accounts"
	admin := loginCookie(serveLogin(g, "POST", session, `{"user":"reader","key":"`+strings.Repeat("r", 40)+`"}`, nil), "iot_console")
	if w := serveLogin(g, "GET", accounts, "", admin); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	if w := serveLogin(g, "GET", "/console/api/tenants/factory/overview", "", admin); w.Code != 403 {
		t.Fatal("platform admin gained tenant access", w.Code)
	}
	create := func(access string, status int) {
		t.Helper()
		body := fmt.Sprintf(`{"username":"auditor","email":"user@example.org","key":%q,"access":%s}`, strings.Repeat("a", 40), access)
		if w := serveLogin(g, "POST", accounts, body, admin); w.Code != status {
			t.Fatal(w.Code, w.Body)
		}
	}
	create(`{}`, 400)
	create(`{"audit":true}`, 201)
	callback, flow := authorize(t, g)
	cookie := loginCookie(serveLogin(g, "GET", callback, "", flow), "iot_console")
	w := serveLogin(g, "GET", session, "", cookie)
	var access Access
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &access) != nil || !access.Audit || access.Tenants == nil || len(access.Tenants) != 0 {
		t.Fatal(w.Code, w.Body)
	}
	for path, code := range map[string]int{"/console/api/audit-events": 200, accounts: 403, "/console/api/tenants/factory/overview": 403} {
		if w := serveLogin(g, "GET", path, "", cookie); w.Code != code {
			t.Fatalf("%s: HTTP %d", path, w.Code)
		}
	}
	if w := serveLogin(g, "PUT", accounts+"/auditor", `{"revision":1,"access":{"tenants":{}}}`, admin); w.Code != 400 {
		t.Fatalf("removed last grant from active user: HTTP %d", w.Code)
	}
}

func TestOIDCAutoProvisionAndResync(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	issuer := testIssuer(t, "")
	g := oidcGateway(t, issuer, testOrigin, db, separateAdmin)
	callback, flow := authorize(t, g)
	w := serveLogin(g, "GET", callback, "", flow)
	if w.Header().Get("Location") != "/console/?oidc=pending" || loginCookie(w, "iot_console") != nil {
		t.Fatal("unassigned identity gained access", w.Header())
	}
	const sessionPath = "/console/api/session"
	w = serveLogin(g, "POST", sessionPath, `{"user":"reader","key":"`+strings.Repeat("r", 40)+`"}`, nil)
	admin := loginCookie(w, "iot_console")
	w = serveLogin(g, "GET", "/console/api/accounts", "", admin)
	var directory struct{ Items []accountRow }
	if json.Unmarshal(w.Body.Bytes(), &directory) != nil || len(directory.Items) != 2 {
		t.Fatal(w.Body.String())
	}
	p := directory.Items[0]
	if !p.OIDCOnly || p.Email != "user@example.org" || p.DisplayName != "reader" || p.ManageUsers || len(p.Tenants) != 0 {
		t.Fatalf("unexpected provisioning: %+v", p)
	}
	edit := "/console/api/accounts/" + p.Username
	body := `{"revision":1,"access":{"tenants":{"factory":{"write":true}}}}`
	w = serveLogin(g, "PUT", edit, `{"key":"`+strings.Repeat("x", 40)+`",`+body[1:], admin)
	if w.Code != 400 {
		t.Fatal("local key enabled", w.Code)
	}
	w = serveLogin(g, "PUT", edit, `{"email":"transfer@example.org",`+body[1:], admin)
	if w.Code != 400 {
		t.Fatal("SSO-only identity transferred", w.Code)
	}
	w = serveLogin(g, "PUT", edit, body, admin)
	if w.Code >= 300 {
		t.Fatal(w.Body.String())
	}
	// Reconfigure the trusted provider. Both issuer and subject change, while
	// the same mailbox still refers to the account that received the grant.
	g = oidcGateway(t, testIssuer(t, "other-subject"), testOrigin, db, separateAdmin)
	callback, flow = authorize(t, g)
	cookie := loginCookie(serveLogin(g, "GET", callback, "", flow), "iot_console")
	if cookie == nil {
		t.Fatal("approved identity not admitted")
	}
	w = serveLogin(g, "GET", sessionPath, "", cookie)
	var current struct {
		User, DisplayName string
		Access
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &current) != nil || current.User != p.Username || current.DisplayName != "New Name" || !current.Tenants["factory"].Write || current.ManageUsers {
		t.Fatal(w.Body.String())
	}
	var email string
	var revision int
	if err := db.QueryRow(`SELECT email,revision FROM console_accounts WHERE username=$1 AND last_oidc_login_at IS NOT NULL`, p.Username).Scan(&email, &revision); err != nil || email != "user@example.org" || revision != 2 {
		t.Fatalf("profile sync %s %d %v", email, revision, err)
	}
	if w = serveLogin(g, "POST", sessionPath, fmt.Sprintf(`{"user":%q,"key":%q}`, p.Username, strings.Repeat("x", 40)), nil); w.Code != 401 {
		t.Fatal("local login permitted")
	}
}

func TestOIDCConcurrentFirstLoginByEmail(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	issuer := testIssuer(t, "")
	defaults := func(c *config) { separateAdmin(c); c.OIDC.DefaultTenants = []string{"factory"} }
	a, b := oidcGateway(t, issuer, testOrigin, db, defaults), oidcGateway(t, issuer, testOrigin, db, defaults)
	const count = 8
	results := make(chan string, count)
	for i := 0; i < count; i++ {
		g := []*gateway{a, b}[i%2]
		go func() {
			name, err := g.syncIdentity(t.Context(), &oidcProfile{Email: "user@example.org", DisplayName: "reader"})
			if err != nil {
				t.Error(err)
			}
			results <- name
		}()
	}
	name := <-results
	for i := 1; i < count; i++ {
		if next := <-results; next != name || name == "" || name == "reader" {
			t.Errorf("accounts %q and %q", name, next)
		}
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM console_audit WHERE action='account.oidc.create'
 AND changes->'before'='null'::jsonb AND changes ? 'after'`).Scan(&n); err != nil || n != 1 {
		t.Fatal("expected one creation audit", n, err)
	}
	callback, flow := authorize(t, a)
	cookie := loginCookie(serveLogin(b, "GET", callback, "", flow), "iot_console")
	if cookie == nil {
		t.Fatal("default tenant login failed")
	}
	account, err := a.lookup(t.Context(), name)
	if err != nil || len(account.Tenants) != 1 || !reflect.DeepEqual(account.Tenants["factory"], Grant{}) || account.ManageUsers {
		t.Fatal("expected only read access", err)
	}
	other := oidcGateway(t, testIssuer(t, "other-subject"), testOrigin, db, defaults)
	if w := serveLogin(other, "GET", "/console/api/session", "", cookie); w.Code != 401 {
		t.Fatal("old issuer session still valid")
	}
	callback, flow = authorize(t, other)
	newCookie := loginCookie(serveLogin(other, "GET", callback, "", flow), "iot_console")
	if newCookie == nil {
		t.Fatal("new issuer login failed")
	}
	w := serveLogin(other, "GET", "/console/api/session", "", newCookie)
	var session struct{ User string }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &session) != nil || session.User != name {
		t.Fatal("new issuer created a second account", w.Body.String())
	}
}

func TestOIDCMissingOrUnverifiedEmailCannotProvision(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	for _, fault := range []string{"missing-email", "missing-verification", "unverified", "bad-verification", "bad-email"} {
		g := oidcGateway(t, testIssuer(t, fault), testOrigin, db, separateAdmin)
		callback, flow := authorize(t, g)
		w := serveLogin(g, "GET", callback, "", flow)
		if w.Header().Get("Location") != "/console/?oidc=email" || loginCookie(w, "iot_console") != nil {
			t.Fatalf("unexpected callback for %s: %v", fault, w.Header())
		}
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM console_accounts").Scan(&n); err != nil || n != 1 {
		t.Fatal("unexpected account after rejected sign-in", n, err)
	}
}

func TestOIDCMailboxChangeDoesNotTransferGrants(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	g := oidcGateway(t, testIssuer(t, "new-email"), testOrigin, db)
	callback, flow := authorize(t, g)
	cookie := loginCookie(serveLogin(g, "GET", callback, "", flow), "iot_console")
	if cookie == nil {
		t.Fatal("configured local account not linked")
	}
	callback, flow = authorize(t, g)
	w := serveLogin(g, "GET", callback, "", flow)
	if w.Header().Get("Location") != "/console/?oidc=pending" || loginCookie(w, "iot_console") != nil {
		t.Fatal("same subject changed mailbox and inherited admin", w.Header())
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM console_accounts WHERE email='another@example.org' AND key_hash='' AND access='{"tenants":{}}'`).Scan(&n); err != nil || n != 1 {
		t.Fatal("missing pending identity", n, err)
	}
}

func TestOIDCAdminAssignedMailbox(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	g := oidcGateway(t, testIssuer(t, ""), testOrigin, db, separateAdmin)
	admin := loginCookie(serveLogin(g, "POST", "/console/api/session", `{"user":"reader","key":"`+strings.Repeat("r", 40)+`"}`, nil), "iot_console")
	const accounts = "/console/api/accounts"
	key := strings.Repeat("k", 40)
	access := `"access":{"tenants":{"factory":{"write":true}}}`
	create := fmt.Sprintf(`{"username":"staff","email":" User@Example.ORG ","key":%q,%s}`, key, access)
	if w := serveLogin(g, "POST", accounts, create, admin); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	var cookie *http.Cookie
	for range 2 {
		callback, flow := authorize(t, g)
		cookie = loginCookie(serveLogin(g, "GET", callback, "", flow), "iot_console")
		w := serveLogin(g, "GET", "/console/api/session", "", cookie)
		var current struct {
			User string
			Access
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &current) != nil || current.User != "staff" || !current.Tenants["factory"].Write || current.ManageUsers {
			t.Fatal("local access not preserved", w.Body.String())
		}
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM console_audit a JOIN console_accounts u ON u.username=a.target
 WHERE a.action='account.oidc.link' AND a.target='staff'
 AND changes->'before'=u.access AND changes->'after'=u.access AND changes @> '{"keyChanged":false}'`).Scan(&n); err != nil || n != 1 {
		t.Fatal("expected one link audit", n, err)
	}
	save := func(email string, code int) {
		t.Helper()
		w := serveLogin(g, "PUT", accounts+"/staff", fmt.Sprintf(`{"revision":1,"email":%q,%s}`, email, access), admin)
		if w.Code != code {
			t.Fatal(email, w.Code, w.Body.String())
		}
	}
	save("", 400)
	save("ADMIN@example.org", 409)
	save("new@example.org", 200)
	if w := serveLogin(g, "GET", "/console/api/session", "", cookie); w.Code != 401 {
		t.Fatal("old mailbox session retained", w.Code)
	}
	if w := serveLogin(g, "POST", "/console/api/session", fmt.Sprintf(`{"user":"staff","key":%q}`, key), nil); w.Code != 204 {
		t.Fatal("local key lost", w.Code)
	}
	if err := db.QueryRow(`SELECT count(*) FROM console_accounts WHERE username='staff' AND email='new@example.org' AND display_name='' AND last_oidc_login_at IS NULL`).Scan(&n); err != nil || n != 1 {
		t.Fatal("stale profile", n, err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM console_audit WHERE action='account.update' AND target='staff' AND changes @> '{"emailChanged":true}' AND changes::text NOT LIKE '%@%'`).Scan(&n); err != nil || n != 1 {
		t.Fatal("missing email change audit", n, err)
	}
}

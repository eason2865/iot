package console

import (
	"encoding/json"
	"fmt"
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

func TestOIDCAutoProvisionAndResync(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	issuer := testIssuer(t, "")
	g := oidcGateway(t, issuer, testOrigin, db, func(c *oidcConfig) { c.Subjects = nil })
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
	if !p.OIDCOnly || p.OIDC == nil || p.OIDC.Issuer != issuer || p.OIDC.Subject != "org-42" || p.OIDC.Email != "user@example.org" || p.OIDC.DisplayName != "reader" || p.ManageUsers || len(p.Tenants) != 0 {
		t.Fatalf("unexpected provisioning: %+v", p)
	}
	edit := "/console/api/accounts/" + p.Username
	body := `{"revision":1,"access":{"tenants":{"factory":{"write":true}}}}`
	w = serveLogin(g, "PUT", edit, `{"key":"`+strings.Repeat("x", 40)+`",`+body[1:], admin)
	if w.Code != 400 {
		t.Fatal("local key enabled", w.Code)
	}
	w = serveLogin(g, "PUT", edit, body, admin)
	if w.Code >= 300 {
		t.Fatal(w.Body.String())
	}
	if _, err := db.Exec("UPDATE console_oidc_identities SET display_name='Outdated',email='outdated'"); err != nil {
		t.Fatal(err)
	}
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
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &current) != nil || current.User != p.Username || current.DisplayName != "reader" || !current.Tenants["factory"].Write || current.ManageUsers {
		t.Fatal(w.Body.String())
	}
	var email string
	var revision int
	if err := db.QueryRow(`SELECT email,revision FROM console_oidc_identities JOIN console_accounts USING(username) WHERE subject='org-42'`).Scan(&email, &revision); err != nil || email != "user@example.org" || revision != 2 {
		t.Fatalf("profile sync %s %d %v", email, revision, err)
	}
	if w = serveLogin(g, "POST", sessionPath, fmt.Sprintf(`{"user":%q,"key":%q}`, p.Username, strings.Repeat("x", 40)), nil); w.Code != 401 {
		t.Fatal("local login permitted")
	}
}

func TestOIDCConcurrentFirstLoginAndIssuerIsolation(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	issuer := testIssuer(t, "unverified")
	defaults := func(c *oidcConfig) { c.Subjects = nil; c.DefaultTenants = []string{"factory"} }
	a, b := oidcGateway(t, issuer, testOrigin, db, defaults), oidcGateway(t, issuer, testOrigin, db, defaults)
	const count = 8
	results := make(chan string, count)
	for i := 0; i < count; i++ {
		g := []*gateway{a, b}[i%2]
		go func() {
			name, err := g.syncIdentity(t.Context(), &oidcProfile{Subject: "org-42", DisplayName: "reader"})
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
	if err := db.QueryRow("SELECT count(*) FROM console_audit WHERE action='account.oidc.create'").Scan(&n); err != nil || n != 1 {
		t.Fatal("expected one creation audit", n, err)
	}
	callback, flow := authorize(t, a)
	cookie := loginCookie(serveLogin(b, "GET", callback, "", flow), "iot_console")
	if cookie == nil {
		t.Fatal("default tenant login failed")
	}
	var email string
	if err := db.QueryRow("SELECT email FROM console_oidc_identities WHERE username=$1", name).Scan(&email); err != nil || email != "" {
		t.Fatal("unverified email saved", err)
	}
	account, err := a.lookup(t.Context(), name)
	if err != nil || len(account.Tenants) != 1 || !reflect.DeepEqual(account.Tenants["factory"], Grant{}) || account.ManageUsers {
		t.Fatal("expected only read access", err)
	}
	other := oidcGateway(t, testIssuer(t, ""), testOrigin, db, defaults)
	if w := serveLogin(other, "GET", "/console/api/session", "", cookie); w.Code != 401 {
		t.Fatal("old issuer session still valid")
	}
	second, err := other.syncIdentity(t.Context(), &oidcProfile{Subject: "org-42", DisplayName: "reader"})
	if err != nil || second == "" || second == name {
		t.Fatal("issuers merged", err)
	}
}

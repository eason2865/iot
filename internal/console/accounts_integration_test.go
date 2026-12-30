package console

import (
	"context"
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

	"iot/internal/pgtest"
	pb "iot/proto/core/v1"
)

func isolatedConsoleDB(t testing.TB) (*sql.DB, string) {
	t.Helper()
	fixture := pgtest.Isolated(t)
	return fixture.DB, fixture.DSN
}

type testCommandClient struct{ consoleResources }

func (testCommandClient) CreateCommand(_ context.Context, req *pb.CreateCommandRequest, _ ...grpc.CallOption) (*pb.CreateCommandResponse, error) {
	return &pb.CreateCommandResponse{Command: &pb.Command{Id: "cmd-1", TenantId: req.TenantId, DeviceId: req.DeviceId, Payload: req.Payload}}, nil
}

func TestManagedConsole(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	key := strings.Repeat("k", 48)
	otherKey := strings.Repeat("z", 48)
	cfg := config{SessionKey: strings.Repeat("s", 40), Users: map[string]account{"owner": {Email: "owner@example.org", Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(key))), Access: Access{ManageUsers: true, Audit: true, Tenants: map[string]Grant{"t": {}}}}}, Tenants: map[string]credential{"t": {Management: "tenant-credential"}}}
	makeGateway := func() http.Handler {
		raw, _ := json.Marshal(cfg)
		g, err := Wrap(http.NewServeMux(), string(raw), "", map[string]string{"tenant-credential": "t"}, db, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		g.(*gateway).core = testCommandClient{}
		return g
	}
	a, b := makeGateway(), makeGateway()
	call := func(g http.Handler, c *http.Cookie, method, path, body string, code int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, "https://iot.example/console/api/"+path, strings.NewReader(body))
		r.Header.Set("X-Console-Request", "1")
		r.Header.Set("Idempotency-Key", "request-1")
		if c != nil {
			r.AddCookie(c)
		}
		w := httptest.NewRecorder()
		g.ServeHTTP(w, r)
		if w.Code != code {
			t.Fatalf("%s %s: got %d want %d: %s", method, path, w.Code, code, w.Body.String())
		}
		return w
	}
	login := func(g http.Handler, name, k string) *http.Cookie {
		t.Helper()
		return call(g, nil, "POST", "session", fmt.Sprintf(`{"user":%q,"key":%q}`, name, k), 204).Result().Cookies()[0]
	}
	root := login(a, "owner", key)
	access := Access{Tenants: map[string]Grant{"t": {Write: true, RegisterDevices: true}}}
	body := func(name, k string, rev int, acl Access) string {
		v, _ := json.Marshal(map[string]any{"username": name, "email": name + "@example.org", "key": k, "revision": rev, "access": acl})
		return string(v)
	}
	call(a, root, "POST", "accounts", body("member", otherKey, 0, access), 201)
	member := login(b, "member", otherKey)
	call(b, member, "GET", "accounts", "", 403)
	call(b, member, "GET", "audit-events", "", 403)
	call(b, member, "POST", "tenants/t/devices", `{"deviceId":"d","productId":"p","secret":"sensitive-device-key"}`, 201)
	call(b, member, "POST", "tenants/t/devices/d/commands", `{"payload":{"value":"sensitive-command-payload"}}`, 201)
	access.Tenants["t"] = Grant{}
	call(a, root, "PUT", "accounts/member", body("member", "", 1, access), 200)
	call(b, member, "GET", "session", "", 401)
	call(a, root, "PUT", "accounts/member", body("member", "", 1, access), 409)
	member = login(b, "member", otherKey)
	call(b, member, "POST", "tenants/t/devices/d/commands", "{}", 403)
	call(a, root, "PUT", "accounts/owner", body("owner", "", 1, access), 403)
	// Two editors that both loaded revision 2 cannot overwrite one another.
	results := make(chan int, 2)
	for _, gate := range []http.Handler{a, b} {
		go func(g http.Handler) {
			r := httptest.NewRequest("PUT", "https://iot.example/console/api/accounts/member", strings.NewReader(body("member", "", 2, access)))
			r.AddCookie(root)
			r.Header.Set("X-Console-Request", "1")
			w := httptest.NewRecorder()
			g.ServeHTTP(w, r)
			results <- w.Code
		}(gate)
	}
	first, second := <-results, <-results
	if !(first == 200 && second == 409 || first == 409 && second == 200) {
		t.Fatalf("concurrent statuses %d, %d", first, second)
	}
	access.Disabled = true
	call(a, root, "PUT", "accounts/member", body("member", "", 3, access), 200)
	call(makeGateway(), member, "GET", "session", "", 401)
	call(b, nil, "POST", "session", fmt.Sprintf(`{"user":"member","key":%q}`, otherKey), 401)
	// A failed audit commit rolls back the account mutation in the same transaction.
	if _, err := db.Exec("ALTER TABLE console_audit ADD CHECK (target <> 'blocked' OR http_status IS DISTINCT FROM 201)"); err != nil {
		t.Fatal(err)
	}
	call(a, root, "POST", "accounts", body("blocked", otherKey, 0, access), 503)
	directory := call(a, root, "GET", "accounts", "", 200).Body.String()
	if strings.Contains(directory, "blocked") || strings.Contains(directory, "keyHash") {
		t.Fatal("directory exposed rolled back account or digest")
	}
	all := call(a, root, "GET", "audit-events", "", 200).Body.String()
	for _, secret := range []string{key, otherKey, "sensitive-device-key", "sensitive-command-payload", "tenant-credential"} {
		if strings.Contains(all, secret) {
			t.Fatal("sensitive data in audit")
		}
	}
	var result struct{ Items []auditEvent }
	filtered := call(b, root, "GET", "audit-events?actor=member&tenant=t&target=d&action=command.create&outcome=success", "", 200)
	if json.Unmarshal(filtered.Body.Bytes(), &result) != nil || len(result.Items) != 1 || result.Items[0].Command != "cmd-1" {
		t.Fatal("incorrect filtered command audit")
	}
	denied := call(b, root, "GET", "audit-events?actor=member&tenant=t&target=d&action=command.create&outcome=failed", "", 200)
	if json.Unmarshal(denied.Body.Bytes(), &result) != nil || len(result.Items) != 1 || result.Items[0].Status == nil || *result.Items[0].Status != 403 || result.Items[0].Command != "" {
		t.Fatal("missing denied command audit")
	}
	if !strings.Contains(all, `"before"`) || !strings.Contains(all, `"after"`) {
		t.Fatal("missing grant history")
	}
	if _, err := db.Exec(`INSERT INTO console_audit(actor,action,target) SELECT 'pagination','command.create',n::text FROM generate_series(1,53) n`); err != nil {
		t.Fatal(err)
	}
	type page struct {
		Items      []auditEvent
		NextCursor string
	}
	var firstPage, secondPage page
	list := func(cursor string, out *page) {
		t.Helper()
		w := call(a, root, "GET", "audit-events?actor=pagination&cursor="+cursor, "", 200)
		if err := json.Unmarshal(w.Body.Bytes(), out); err != nil {
			t.Fatal(err)
		}
	}
	list("", &firstPage)
	if len(firstPage.Items) != 50 || firstPage.NextCursor == "" {
		t.Fatal("missing next page")
	}
	list(firstPage.NextCursor, &secondPage)
	if len(secondPage.Items) != 3 || secondPage.NextCursor != "" || secondPage.Items[0].ID >= firstPage.Items[49].ID {
		t.Fatal("incorrect cursor boundary")
	}

}

func TestAccountRequiresUniqueEmail(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	g := oidcGateway(t, "", testOrigin, db)
	admin := loginCookie(serveLogin(g, "POST", "/console/api/session", `{"user":"reader","key":"`+strings.Repeat("r", 40)+`"}`, nil), "iot_console")
	if admin == nil {
		t.Fatal("administrator login failed")
	}
	create := func(name, field string) int {
		body := fmt.Sprintf(`{"username":%q,"key":%q,"access":{"tenants":{"factory":{}}}%s}`, name, strings.Repeat("k", 40), field)
		return serveLogin(g, "POST", "/console/api/accounts", body, admin).Code
	}
	for _, field := range []string{"", `,"email":null`, `,"email":""`, `,"email":"  "`, `,"email":"x@@example.org"`} {
		if code := create("staff", field); code != http.StatusBadRequest {
			t.Fatalf("invalid email %s returned %d", field, code)
		}
	}
	if code := create("staff", `,"email":" User@example.ORG "`); code != http.StatusConflict {
		t.Fatalf("duplicate bootstrap mailbox returned %d", code)
	}
	results := make(chan int, 2)
	go func() { results <- create("one", `,"email":" New+Tag@Example.invalid "`) }()
	go func() { results <- create("two", `,"email":"new+tag@example.invalid"`) }()
	first, second := <-results, <-results
	if !(first == 201 && second == 409 || first == 409 && second == 201) {
		t.Fatalf("concurrent mailbox assignment: %d, %d", first, second)
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM console_accounts WHERE email='new+tag@example.invalid'`).Scan(&n); err != nil || n != 1 {
		t.Fatal("expected one canonical email", n, err)
	}
	for _, email := range []any{nil, "", "  ", "UPPER@example.org", "new+tag@example.invalid"} {
		if _, err := db.Exec(`INSERT INTO console_accounts(username,email,key_hash,access) VALUES('raw',$1,'key','{}')`, email); err == nil {
			t.Fatalf("database accepted %v", email)
		}
	}
}

func TestSessionLookupTimeoutReturnsServiceError(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	g := oidcGateway(t, "", testOrigin, db)
	login := httptest.NewRequest(http.MethodPost, testOrigin+"/console/api/session",
		strings.NewReader(fmt.Sprintf(`{"user":"reader","key":%q}`, strings.Repeat("r", 40))))
	login.Header.Set("X-Console-Request", "1")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, login)
	if w.Code != http.StatusNoContent {
		t.Fatalf("login: %d %s", w.Code, w.Body)
	}
	server := httptest.NewUnstartedServer(g)
	server.Config.WriteTimeout = 3300 * time.Millisecond
	server.Start()
	defer server.Close()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec("LOCK TABLE console_accounts IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/console/api/session", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.AddCookie(loginCookie(w, "iot_console"))
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("blocked session lookup returned %d", resp.StatusCode)
	}
}

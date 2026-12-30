package console

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"golang.org/x/oauth2"

	"iot/internal/instrument"
)

// Serve discovery, one-use codes and signed ID tokens over real HTTP. The
// application must validate both the PKCE challenge and the signed identity.
func testIssuer(t *testing.T, fault string) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	public := &key.PublicKey
	if fault == "signature" {
		key, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.ES256, Key: key}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	s := httptest.NewServer(mux)
	t.Cleanup(s.Close)
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		if fault == "offline" {
			http.Error(w, "offline", 503)
			return
		}
		reply(w, map[string]any{
			"issuer": s.URL, "authorization_endpoint": s.URL + "/auth", "token_endpoint": s.URL + "/token",
			"jwks_uri": s.URL + "/keys", "id_token_signing_alg_values_supported": []string{"ES256"},
		})
	})
	mux.HandleFunc("GET /keys", func(w http.ResponseWriter, r *http.Request) {
		reply(w, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: public, Algorithm: "ES256", Use: "sig"}}})
	})
	var codes sync.Map
	var signIns atomic.Int32
	mux.HandleFunc("GET /auth", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("client_id") != "iot" || q.Get("response_type") != "code" || q.Get("scope") != "openid profile email" ||
			q.Get("code_challenge_method") != "S256" || q.Get("state") == "" || q.Get("nonce") == "" ||
			q.Has("client_secret") || q.Has("code_verifier") {
			http.Error(w, "invalid authorization request", 400)
			return
		}
		code := rand.Text()
		codes.Store(code, q)
		http.Redirect(w, r, q.Get("redirect_uri")+"?"+url.Values{"code": {code}, "state": {q.Get("state")}}.Encode(), 302)
	})
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		client, secret, ok := r.BasicAuth()
		saved, found := codes.LoadAndDelete(r.FormValue("code"))
		if !ok || client != "iot" || secret != "test-secret" || !found {
			http.Error(w, "unauthorized", 401)
			return
		}
		q := saved.(url.Values)
		if r.FormValue("grant_type") != "authorization_code" || r.FormValue("redirect_uri") != q.Get("redirect_uri") ||
			oauth2.S256ChallengeFromVerifier(r.FormValue("code_verifier")) != q.Get("code_challenge") {
			http.Error(w, "invalid token request", 400)
			return
		}
		now := time.Now()
		claims := map[string]any{"iss": s.URL, "aud": client, "sub": "org-42", "nonce": q.Get("nonce"),
			"iat": now.Unix(), "exp": now.Add(time.Minute).Unix(), "preferred_username": "reader", "manageUsers": true, "email": "user@example.org", "email_verified": true}
		switch fault {
		case "iss", "aud", "nonce", "azp":
			claims[fault] = "unexpected"
		case "unverified":
			claims["email_verified"] = false
		case "new-email":
			if signIns.Add(1) > 1 {
				claims["email"] = "another@example.org"
			}
		case "unbound":
			claims["email"] = "another@example.org"
		case "other-subject":
			claims["sub"] = "new-42"
			claims["email"] = "  User@EXAMPLE.org "
			claims["name"] = "New Name"
		case "missing-sub":
			delete(claims, "sub")
		case "missing-email":
			delete(claims, "email")
		case "missing-verification":
			delete(claims, "email_verified")
		case "bad-email":
			claims["email"] = "Name <user@example.org>"
		case "bad-verification":
			claims["email_verified"] = "true"
		case "expired":
			claims["exp"] = now.Add(-time.Minute).Unix()
		}
		id, err := jwt.Signed(signer).Claims(claims).Serialize()
		if err != nil {
			t.Error(err)
			http.Error(w, "signing failed", 500)
			return
		}
		reply(w, map[string]string{"token_type": "Bearer", "access_token": "opaque", "id_token": id})
	})
	return s.URL
}

func oidcGateway(t *testing.T, issuer, origin string, db *sql.DB, options ...func(*config)) *gateway {
	t.Helper()
	c := config{SessionKey: strings.Repeat("s", 40), Tenants: map[string]credential{"factory": {Management: "api-only"}},
		Users: map[string]account{"reader": {Email: "USER@EXAMPLE.ORG", Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Repeat("r", 40)))),
			Access: Access{ManageUsers: db != nil, Tenants: map[string]Grant{"factory": {}}}}}}
	if issuer != "" {
		c.OIDC = &oidcConfig{Issuer: issuer, ClientID: "iot", ClientSecret: "test-secret", RedirectURL: origin + oidcCallback}
	}
	for _, option := range options {
		option(&c)
	}
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	h, err := Wrap(http.NewServeMux(), string(raw), "", map[string]string{"api-only": "factory"}, db, nil, instrument.NewMetrics())
	if err != nil {
		t.Fatal(err)
	}
	return h.(*gateway)
}

const testOrigin = "https://iot.example"

func serveLogin(g *gateway, method, path, body string, cookie *http.Cookie) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, testOrigin+path, strings.NewReader(body))
	r.Header.Set("X-Console-Request", "1")
	if cookie != nil {
		r.AddCookie(cookie)
	}
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	return w
}

func loginCookie(w *httptest.ResponseRecorder, name string) *http.Cookie {
	for _, c := range w.Result().Cookies() {
		if c.Name == name {
			return c
		}
	}
	return nil
}

func authorize(t *testing.T, g *gateway) (string, *http.Cookie) {
	t.Helper()
	w := serveLogin(g, "POST", "/console/api/oidc/start", `{"fragment":"#/factory/tenants"}`, nil)
	var start struct{ URL string }
	cookie := loginCookie(w, oidcCookie)
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &start) != nil || cookie == nil || cookie.Path != oidcCallback ||
		!cookie.Secure || !cookie.HttpOnly || cookie.SameSite != http.SameSiteLaxMode || cookie.MaxAge != 300 {
		t.Fatalf("start %d %s", w.Code, w.Body.String())
	}
	resp, err := g.sso.client.Get(start.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	callback, err := resp.Location()
	if err != nil || resp.StatusCode != 302 || !strings.HasPrefix(callback.String(), testOrigin+oidcCallback+"?") {
		t.Fatalf("authorization %d: %v", resp.StatusCode, err)
	}
	return callback.RequestURI(), cookie
}

func TestOIDCLoginAcrossReplicas(t *testing.T) {
	issuer := testIssuer(t, "")
	a, b := oidcGateway(t, issuer, testOrigin, nil), oidcGateway(t, issuer, testOrigin, nil)
	const sessionPath = "/console/api/session"
	w := serveLogin(a, "GET", sessionPath, "", nil)
	if w.Code != 401 || w.Header().Get("X-Console-OIDC") != "1" {
		t.Fatal("OIDC capability unavailable")
	}
	callback, flow := authorize(t, a)
	w = serveLogin(b, "GET", callback, "", flow)
	c, cleared := loginCookie(w, "iot_console"), loginCookie(w, oidcCookie)
	if w.Code != 303 || w.Header().Get("Location") != "/console/#/factory/tenants" || cleared == nil || cleared.MaxAge >= 0 ||
		c == nil || !c.Secure || !c.HttpOnly || c.SameSite != http.SameSiteStrictMode || c.MaxAge != 8*3600 {
		t.Fatalf("callback %d %s", w.Code, w.Header().Get("Location"))
	}
	w = serveLogin(a, "GET", sessionPath, "", c)
	var access struct {
		User string
		Access
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &access) != nil || access.User != "reader" || access.ManageUsers || len(access.Tenants) != 1 || !reflect.DeepEqual(access.Tenants["factory"], Grant{}) {
		t.Fatal(w.Body.String())
	}
	if w = serveLogin(b, "GET", callback, "", flow); loginCookie(w, "iot_console") != nil {
		t.Fatal("authorization code reused")
	}
	if w = serveLogin(oidcGateway(t, "", testOrigin, nil), "GET", sessionPath, "", c); w.Code != 401 {
		t.Fatal("removed binding still usable")
	}
	w = serveLogin(a, "DELETE", sessionPath, "", c)
	if w.Code != 204 || loginCookie(w, "iot_console").MaxAge >= 0 || loginCookie(w, oidcCookie).MaxAge >= 0 {
		t.Fatal("cookies not cleared")
	}
}

func TestOIDCRejectsInvalidIdentity(t *testing.T) {
	for _, fault := range []string{"iss", "aud", "azp", "signature", "expired", "nonce", "missing-sub", "unbound", "unverified", "missing-verification", "missing-email", "bad-email", "bad-verification"} {
		t.Run(fault, func(t *testing.T) {
			g := oidcGateway(t, testIssuer(t, fault), testOrigin, nil)
			callback, cookie := authorize(t, g)
			w := serveLogin(g, "GET", callback, "", cookie)
			want := "invalid"
			switch fault {
			case "unbound":
				want = "denied"
			case "unverified", "missing-verification", "missing-email", "bad-email", "bad-verification":
				want = "email"
			}
			if w.Code != 303 || w.Header().Get("Location") != "/console/?oidc="+want || loginCookie(w, "iot_console") != nil {
				t.Fatal("unexpected callback result", w.Code, w.Header().Get("Location"))
			}
		})
	}
}

func TestOIDCFlowGuards(t *testing.T) {
	g := oidcGateway(t, testIssuer(t, ""), testOrigin, nil)
	const start = "/console/api/oidc/start"
	if w := serveLogin(g, "POST", start, `{"fragment":"https://other.example/"}`, nil); w.Code != 400 {
		t.Fatal("external redirect accepted")
	}
	r := httptest.NewRequest("POST", testOrigin+start, strings.NewReader("{}"))
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	if w.Code != 403 {
		t.Fatal("unguarded login request")
	}
	callback, flow := authorize(t, g)
	_, other := authorize(t, g)
	expired := *flow
	data, _ := base64.RawURLEncoding.DecodeString(flow.Value)
	var old oidcFlow
	if err := json.Unmarshal(data, &old); err != nil {
		t.Fatal(err)
	}
	old.Expires = time.Now().Add(-time.Minute).Unix()
	data, _ = json.Marshal(old)
	expired.Value = base64.RawURLEncoding.EncodeToString(data)
	stale, _ := url.Parse(callback)
	q := stale.Query()
	q.Set("state", g.flowState(expired.Value))
	stale.RawQuery = q.Encode()
	for _, tc := range []struct {
		path   string
		cookie *http.Cookie
	}{
		{stale.RequestURI(), &expired}, {callback, nil}, {callback, other}, {callback + "&state=duplicate", flow}, {callback + "&iss=other", flow}, {callback + "&error=denied", flow},
	} {
		w = serveLogin(g, "GET", tc.path, "", tc.cookie)
		if w.Header().Get("Location") != "/console/?oidc=invalid" || loginCookie(w, "iot_console") != nil {
			t.Fatal("accepted invalid callback")
		}
	}
	if w = serveLogin(g, "GET", callback, "", flow); loginCookie(w, "iot_console") == nil {
		t.Fatal("invalid callbacks consumed valid code")
	}
}

func TestOIDCLocalFallback(t *testing.T) {
	g := oidcGateway(t, testIssuer(t, "offline"), testOrigin, nil)
	if w := serveLogin(g, "POST", "/console/api/oidc/start", "{}", nil); w.Code != 503 {
		t.Fatal(w.Code)
	}
	w := serveLogin(g, "POST", "/console/api/session", `{"user":"reader","key":"`+strings.Repeat("r", 40)+`"}`, nil)
	if w.Code != 204 || loginCookie(w, "iot_console") == nil {
		t.Fatal("local login unavailable")
	}
	for _, mutate := range []func(*oidcConfig){
		func(c *oidcConfig) { c.Issuer = "http://login.example" },
		func(c *oidcConfig) { c.RedirectURL = testOrigin + "/elsewhere" },
		func(c *oidcConfig) { c.ClientSecret = "" },
		func(c *oidcConfig) { c.DefaultTenants = []string{"factory"} },
	} {
		c := *g.OIDC
		mutate(&c)
		if _, err := newOIDCLogin(&c, true, g.sso.staticUsers, g.Tenants); err == nil {
			t.Fatal("invalid OIDC configuration accepted")
		}
	}
}

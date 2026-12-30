package console

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"

	"iot/internal/contracts"
)

const (
	oidcCallback = "/console/api/oidc/callback"
	oidcCookie   = "iot_oidc_flow"
	flowLifetime = 5 * time.Minute
	oidcTimeout  = 12 * time.Second
)

type oidcConfig struct {
	Issuer         string   `json:"issuer"`
	ClientID       string   `json:"clientId"`
	ClientSecret   string   `json:"clientSecret"`
	RedirectURL    string   `json:"redirectURL"`
	DefaultTenants []string `json:"defaultTenants,omitempty"`
}

type oidcLogin struct {
	config      *oidcConfig
	staticUsers map[string]string
	client      *http.Client
	mu          sync.Mutex
	provider    *oidc.Provider
}

func oidcURL(raw string) (*url.URL, bool) {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Hostname() == "" || strings.ContainsAny(raw, "#\\") {
		return nil, false
	}
	return u, u.Scheme == "https" || (u.Scheme == "http" && loopbackHost(u.Hostname()))
}

func newOIDCLogin(c *oidcConfig, static bool, emails map[string]string, tenants map[string]credential) (*oidcLogin, error) {
	issuer, ok := oidcURL(c.Issuer)
	if !ok || len(c.Issuer) > 1024 || issuer.RawQuery != "" || issuer.ForceQuery || strings.TrimSpace(c.ClientID) == "" || strings.TrimSpace(c.ClientSecret) == "" {
		return nil, errors.New("invalid console OIDC issuer or client credentials")
	}
	redirect, ok := oidcURL(c.RedirectURL)
	if !ok || redirect.EscapedPath() != oidcCallback || redirect.RawQuery != "" || redirect.ForceQuery {
		return nil, errors.New("invalid console OIDC redirectURL")
	}
	if static && (len(emails) == 0 || len(c.DefaultTenants) > 0) {
		return nil, errors.New("static console OIDC requires account emails and does not support default tenants")
	}
	for _, tenant := range c.DefaultTenants {
		if _, ok := tenants[tenant]; !ok {
			return nil, errors.New("invalid console OIDC default tenant")
		}
	}
	if !static {
		emails = nil // The database owns assignments after bootstrap.
	}
	return &oidcLogin{config: c, staticUsers: emails, client: &http.Client{
		Timeout: oidcTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// Account matching uses email alone. A session is also scoped to the
// current provider and client so replacing either requires a fresh login.
func (s *oidcLogin) binding(email string) string {
	data, _ := json.Marshal([3]string{s.config.Issuer, s.config.ClientID, email})
	sum := sha256.Sum256(data)
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// Discover lazily so an IdP outage never prevents local access or gateway startup.
func (s *oidcLogin) discover(ctx context.Context) (*oidc.Provider, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.provider != nil {
		return s.provider, nil
	}
	p, err := oidc.NewProvider(ctx, s.config.Issuer)
	if err != nil {
		return nil, err
	}
	var metadata oidc.ProviderConfig
	if err = p.Claims(&metadata); err != nil {
		return nil, err
	}
	for _, raw := range []string{metadata.AuthURL, metadata.TokenURL, metadata.JWKSURL} {
		u, ok := oidcURL(raw)
		if !ok || (u.Scheme == "http" && !strings.HasPrefix(s.config.Issuer, "http://")) {
			return nil, errors.New("invalid OIDC endpoint")
		}
	}
	s.provider = p
	return p, nil
}

func (s *oidcLogin) oauth(p *oidc.Provider) *oauth2.Config {
	return &oauth2.Config{ClientID: s.config.ClientID, ClientSecret: s.config.ClientSecret,
		Endpoint: p.Endpoint(), RedirectURL: s.config.RedirectURL, Scopes: []string{oidc.ScopeOpenID, "profile", "email"}}
}

// Only the short-lived authorization flow needs to survive a cross-site GET.
// Every gateway replica verifies it with the same session key.
type oidcFlow struct {
	Verifier string
	Nonce    string
	Expires  int64
	Fragment string
}

func setFlowCookie(w http.ResponseWriter, r *http.Request, value string, age int) {
	http.SetCookie(w, &http.Cookie{Name: oidcCookie, Path: oidcCallback, Value: value, MaxAge: age,
		HttpOnly: true, Secure: secureCookie(r), SameSite: http.SameSiteLaxMode})
}

func (g *gateway) flowState(data string) string {
	return g.mac("oidc-flow:"+g.sso.config.Issuer+"\x00"+g.sso.config.ClientID+"\x00"+data, account{})
}

func (g *gateway) startOIDC(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Fragment string `json:"fragment"`
	}
	if contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, 2048), &input) != nil ||
		(input.Fragment != "" && (!strings.HasPrefix(input.Fragment, "#/") || strings.IndexFunc(input.Fragment, unicode.IsControl) >= 0 || len(input.Fragment) > 1024)) {
		http.Error(w, "登录请求无效", 400)
		return
	}
	if !extendWriteDeadline(w, oidcTimeout+2*time.Second) {
		return
	}
	ctx, cancel := context.WithTimeout(oidc.ClientContext(r.Context(), g.sso.client), oidcTimeout)
	defer cancel()
	p, err := g.sso.discover(ctx)
	if err != nil {
		http.Error(w, "统一登录服务暂不可用，请稍后重试", 503)
		return
	}
	flow := oidcFlow{Verifier: oauth2.GenerateVerifier(), Nonce: rand.Text(), Expires: time.Now().Add(flowLifetime).Unix(), Fragment: input.Fragment}
	raw, _ := json.Marshal(flow)
	data := base64.RawURLEncoding.EncodeToString(raw)
	if len(data) > 3500 {
		http.Error(w, "登录请求无效", 400)
		return
	}
	setFlowCookie(w, r, data, int(flowLifetime.Seconds()))
	address := g.sso.oauth(p).AuthCodeURL(g.flowState(data), oidc.Nonce(flow.Nonce), oauth2.S256ChallengeOption(flow.Verifier))
	reply(w, map[string]string{"url": address})
}

func (g *gateway) finishOIDC(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Referrer-Policy", "no-referrer")
	fail := func(reason string) {
		http.Redirect(w, r, "/console/?oidc="+reason, http.StatusSeeOther)
	}
	cookie, err := r.Cookie(oidcCookie)
	q, parseErr := url.ParseQuery(r.URL.RawQuery)
	if err != nil || parseErr != nil || len(q["state"]) != 1 || !hmac.Equal([]byte(q.Get("state")), []byte(g.flowState(cookie.Value))) {
		fail("invalid")
		return
	}
	setFlowCookie(w, r, "", -1)
	raw, err := base64.RawURLEncoding.DecodeString(cookie.Value)
	var flow oidcFlow
	if err != nil || json.Unmarshal(raw, &flow) != nil || flow.Expires <= time.Now().Unix() ||
		(q.Has("iss") && (len(q["iss"]) != 1 || q.Get("iss") != g.sso.config.Issuer)) ||
		q.Has("error") || len(q["code"]) != 1 || q.Get("code") == "" {
		fail("invalid")
		return
	}
	if !extendWriteDeadline(w, oidcTimeout+2*time.Second) {
		return
	}
	ctx, cancel := context.WithTimeout(oidc.ClientContext(r.Context(), g.sso.client), oidcTimeout)
	defer cancel()
	profile, err := g.sso.identity(ctx, q.Get("code"), flow)
	if errors.Is(err, errOIDCEmail) {
		fail("email")
		return
	}
	if err != nil {
		fail("invalid")
		return
	}
	name, err := g.syncIdentity(ctx, profile)
	if err != nil {
		fail("unavailable")
		return
	}
	if name == "" {
		fail("denied")
		return
	}
	a, err := g.lookup(ctx, name)
	if err != nil {
		fail("unavailable")
		return
	}
	if a.Disabled || a.Email != profile.Email {
		fail("denied")
		return
	}
	if len(a.Tenants) == 0 {
		fail("pending")
		return
	}
	g.issueSession(w, r, name, a, g.sso.binding(profile.Email))
	w.Header().Set("Location", "/console/"+flow.Fragment)
	w.WriteHeader(http.StatusSeeOther)
}

var errOIDCEmail = errors.New("verified OIDC email required")

func (s *oidcLogin) identity(ctx context.Context, code string, flow oidcFlow) (*oidcProfile, error) {
	p, err := s.discover(ctx)
	if err != nil {
		return nil, err
	}
	token, err := s.oauth(p).Exchange(ctx, code, oauth2.VerifierOption(flow.Verifier))
	if err != nil {
		return nil, err
	}
	raw, _ := token.Extra("id_token").(string)
	id, err := p.Verifier(&oidc.Config{ClientID: s.config.ClientID}).Verify(ctx, raw)
	if err != nil {
		return nil, err
	}
	var claims map[string]any
	if id.Claims(&claims) != nil || !validSubject(id.Subject) || id.Issuer != s.config.Issuer || id.Nonce != flow.Nonce ||
		id.IssuedAt.IsZero() || id.IssuedAt.After(time.Now().Add(time.Minute)) {
		return nil, errors.New("invalid OIDC identity")
	}
	if azp, present := claims["azp"]; (len(id.Audience) > 1 || present) && azp != s.config.ClientID {
		return nil, errors.New("invalid OIDC authorized party")
	}
	email, _ := claims["email"].(string)
	email = normalizeEmail(email)
	if claims["email_verified"] != true || email == "" {
		return nil, errOIDCEmail
	}
	name, _ := claims["name"].(string)
	if name = profileText(name); name == "" {
		preferred, _ := claims["preferred_username"].(string)
		name = profileText(preferred)
	}
	return &oidcProfile{Email: email, DisplayName: name}, nil
}

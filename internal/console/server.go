// Package console serves the browser application and its tenant-scoped session API.
package console

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"embed"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"

	"iot/internal/contracts"
	"iot/internal/iam"
	"iot/internal/instrument"
	"iot/internal/managementwire"
	"iot/internal/objectstore"
	corev1 "iot/proto/core/v1"
)

//go:embed all:static
var assets embed.FS

type Grant = iam.Grant

type Access struct {
	ManageUsers    bool `json:"manageUsers,omitempty"`
	Audit          bool `json:"audit,omitempty"`
	Disabled       bool `json:"disabled,omitempty"`
	PlatformAlerts bool `json:"platformAlerts,omitempty"`

	Tenants map[string]Grant `json:"tenants"`
}

func (a Access) hasGrant() bool {
	return len(a.Tenants) > 0 || a.ManageUsers || a.Audit || a.PlatformAlerts
}

func (a *Access) ensureTenants() {
	if a.Tenants == nil {
		a.Tenants = map[string]Grant{}
	}
}

type account struct {
	Access
	Email       string `json:"email"`
	displayName string
	Digest      string `json:"keyHash"`
	Revision    int64  `json:"-"`
}

type credential struct {
	Management string `json:"management"`
	Operator   string `json:"operator"`
}

type config struct {
	OIDC       *oidcConfig           `json:"oidc,omitempty"`
	AlertToken string                `json:"alertToken,omitempty"`
	GrafanaURL string                `json:"grafanaURL,omitempty"`
	SessionKey string                `json:"sessionKey"`
	Users      map[string]account    `json:"users"`
	Tenants    map[string]credential `json:"tenants"`
}

type gateway struct {
	sso            *oidcLogin
	objects        *objectstore.Store
	downloadOrigin string
	firmwareKeys   map[string]map[string][]byte
	uploadOrigin   string
	ota            corev1.OTAServiceClient
	http.Handler
	config
	db        *sql.DB
	mux       *http.ServeMux
	agent     string
	client    *http.Client
	core      corev1.CoreServiceClient
	access    corev1.DeviceAccessServiceClient
	insights  corev1.InsightServiceClient
	fleet     corev1.FleetServiceClient
	logs      *podLogs
	letters   *letterBroker
	deviceMux *http.ServeMux
}

const agentRequestTimeout = 55 * time.Second
const agentWriteTimeout = agentRequestTimeout + auditFinishTimeout + responseFlushTimeout

func Wrap(router http.Handler, raw, agent string, tokens map[string]string, db *sql.DB, conn grpc.ClientConnInterface, metrics *instrument.Metrics) (http.Handler, error) {
	g := &gateway{Handler: router, db: db, mux: http.NewServeMux(), agent: strings.TrimRight(agent, "/"), client: &http.Client{Timeout: agentRequestTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if raw != "" {
		var err error
		if err = g.configureFirmwareStorage(); err != nil {
			return nil, err
		}
		g.logs, err = newPodLogs()
		if err != nil {
			return nil, err
		}
		g.letters = newLetterBroker()
	}
	if db != nil && raw == "" {
		return nil, errors.New("managed access requires CONSOLE_CONFIG")
	}
	if raw != "" {
		if err := contracts.DecodeRequestJSON(strings.NewReader(raw), &g.config); err != nil || len(g.SessionKey) < 32 || (db == nil && len(g.Users) == 0) {
			return nil, errors.New("invalid console configuration")
		}
		emails, err := configuredEmails(g.Users)
		if err != nil {
			return nil, err
		}
		if g.OIDC != nil {
			g.sso, err = newOIDCLogin(g.OIDC, db == nil, emails, g.Tenants)
			if err != nil {
				return nil, err
			}
		}
		if g.GrafanaURL != "" {
			u, err := url.Parse(g.GrafanaURL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil {
				return nil, errors.New("invalid console Grafana URL")
			}
		}
		for tenant, c := range g.Tenants {
			if !contracts.IsValidTenantID(tenant) || tokens[c.Management] != tenant {
				return nil, errors.New("console requires a registered management token per tenant")
			}
		}
		for name, a := range g.Users {
			if db == nil && (a.ManageUsers || a.Audit || a.Disabled) {
				return nil, errors.New("managed console accounts require CONSOLE_DB_DSN")
			}
			digest, err := hex.DecodeString(a.Digest)
			if name == "" || err != nil || len(digest) != sha256.Size || (!a.Disabled && !a.hasGrant()) {
				return nil, errors.New("invalid console account")
			}
			a.ensureTenants()
			g.Users[name] = a
			if a.PlatformAlerts && !g.alertsAvailable() {
				return nil, errors.New("platform alert access requires an agent credential")
			}
			for t, grant := range a.Tenants {
				c, ok := g.Tenants[t]
				if !ok || !grant.Valid() || len(grant.Roles) > 0 || !g.supportsGrant(c, grant) {
					return nil, errors.New("invalid console tenant grant")
				}
			}
		}
	}
	if db != nil {
		if err := g.bootstrapAccounts(); err != nil {
			return nil, err
		}
		g.mux.HandleFunc("GET /console/api/accounts", g.boundedRoute(auditRule{}, g.listAccounts))
		registerChange := func(pattern string, rule auditRule, handler http.HandlerFunc) {
			rule.transactional = true
			g.mux.HandleFunc(pattern, g.boundedRoute(rule, handler))
		}
		registerChange("POST /console/api/roles", auditRule{action: "role.create", field: "name", limit: tenantRequestLimit}, g.changeRole)
		registerChange("PUT /console/api/roles/{role}", auditRule{action: "role.update", path: "role"}, g.changeRole)
		registerChange("DELETE /console/api/roles/{role}", auditRule{action: "role.delete", path: "role"}, g.changeRole)
		registerChange("POST /console/api/accounts", auditRule{action: "account.create", field: "username", limit: tenantRequestLimit}, g.changeAccount)
		registerChange("PUT /console/api/accounts/{user}", auditRule{action: "account.update", path: "user"}, g.changeAccount)
		g.mux.HandleFunc("GET /console/api/audit-events", g.boundedRoute(auditRule{}, g.listAudit))
	}
	g.mux.HandleFunc("GET /console/{$}", func(w http.ResponseWriter, r *http.Request) { http.ServeFileFS(w, r, assets, "static/dist/index.html") })
	g.mux.HandleFunc("GET /console/assets/{file}", func(w http.ResponseWriter, r *http.Request) {
		f := r.PathValue("file")
		if strings.ContainsAny(f, "/\\") || strings.HasPrefix(f, ".") {
			http.NotFound(w, r)
			return
		}
		http.ServeFileFS(w, r, assets, "static/dist/assets/"+f)
	})
	g.mux.HandleFunc("POST /console/api/session", g.boundedRoute(auditRule{}, g.login))
	g.mux.HandleFunc("DELETE /console/api/session", func(w http.ResponseWriter, r *http.Request) {
		g.cookie(w, r, "", -1)
		if g.sso != nil {
			setFlowCookie(w, r, "", -1)
		}
		w.WriteHeader(204)
	})
	g.mux.HandleFunc("GET /console/api/session", func(w http.ResponseWriter, r *http.Request) {
		a := current(r)
		a.ensureTenants()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"user": a.name, "displayName": a.displayName, "tenants": a.Tenants, "grafanaURL": g.GrafanaURL, "platformAlerts": a.PlatformAlerts, "manageUsers": a.ManageUsers, "audit": a.Audit, "fleet": g.fleet != nil, "deviceAccess": g.access != nil, "otaUploadOrigin": g.uploadOrigin})
	})
	g.mux.HandleFunc("GET /console/api/monitoring", g.platformOps)
	g.mux.HandleFunc("GET /console/api/alerts", g.platformOps)
	alertHandler := g.boundedRoute(auditRule{action: "alert.question", path: "id"}, g.alertConversation, agentWriteTimeout)
	g.mux.HandleFunc("POST /console/api/tenants/{tenant}/alerts/{id}/messages", func(w http.ResponseWriter, r *http.Request) {
		if !alertAccess(w, r) {
			return
		}
		alertHandler(w, r)
	})
	g.mux.HandleFunc("POST /console/api/tenants/{tenant}/alerts/{id}/confirmations", g.confirmAlertAction)
	for suffix, tool := range map[string]string{"logs": contracts.ReadAlertLogs, "dead-letters": contracts.ReadDeadLetters} {
		g.mux.HandleFunc("GET /console/api/tenants/{tenant}/alerts/{id}/"+suffix, func(w http.ResponseWriter, r *http.Request) {
			if alertAccess(w, r) {
				g.inspectAlert(w, r, tool)
			}
		})
	}
	g.mux.HandleFunc("POST /console/api/tenants/{tenant}/alerts/{id}/replay-previews", g.previewReplay)
	g.registerManagement(metrics)
	g.registerCommandDiagnosis()
	if conn != nil {
		g.core = corev1.NewCoreServiceClient(conn)
		g.access = corev1.NewDeviceAccessServiceClient(conn)
		g.fleet = corev1.NewFleetServiceClient(conn)
		g.ota = corev1.NewOTAServiceClient(conn)
		g.deviceMux = http.NewServeMux()
		g.registerOTADevices()
		g.deviceMux.HandleFunc("POST /device-api/v1/tenants/{tenant}/devices/{device}/telemetry/receipts", g.readTelemetryReceipts)
		g.deviceMux.HandleFunc("GET /device-api/v1/tenants/{tenant}/devices/{device}/access", g.readDeviceAccess)
		if raw != "" {
			g.insights = corev1.NewInsightServiceClient(conn)
			g.registerOTA()
			g.registerInsights()
			g.registerFleet()
			g.registerDeviceAccess()
		}
	}
	return g, nil
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if g.deviceMux != nil && strings.HasPrefix(r.URL.Path, "/device-api/") {
		g.boundedRoute(auditRule{}, g.deviceMux.ServeHTTP)(w, r)
		return
	}
	if r.URL.Path != "/console" && !strings.HasPrefix(r.URL.Path, "/console/") {
		g.Handler.ServeHTTP(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	csp := "default-src 'self'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'"
	if g.uploadOrigin != "" {
		csp += "; connect-src 'self' " + g.uploadOrigin
	}
	w.Header().Set("Content-Security-Policy", csp)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.Method != "GET" && r.Method != "HEAD" && (r.Header.Get("X-Console-Request") != "1" || r.Header.Get("Sec-Fetch-Site") == "cross-site") {
		http.Error(w, "请求来源无效", 403)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/console/api/") && len(g.Users) == 0 && g.db == nil {
		http.Error(w, "控制台尚未配置人员账号", 503)
		return
	}
	if g.sso != nil {
		// These two exact routes are the only unauthenticated OIDC endpoints.
		switch {
		case r.URL.Path == "/console/api/session":
			w.Header().Set("X-Console-OIDC", "1")
		case r.URL.Path == "/console/api/oidc/start" && r.Method == http.MethodPost:
			g.startOIDC(w, r)
			return
		case r.URL.Path == oidcCallback && r.Method == http.MethodGet:
			g.finishOIDC(w, r)
			return
		}
	}
	if strings.HasPrefix(r.URL.Path, "/console/api/") && !(r.URL.Path == "/console/api/session" && (r.Method == "POST" || r.Method == "DELETE")) {
		// Resolve the session before starting a route's own budget. A blocked
		// account lookup must neither exhaust the connection write deadline
		// nor shorten a slow history query or firmware registration.
		if g.db != nil && !extendWriteDeadline(w, managementwire.RPCTimeout+responseFlushTimeout) {
			return
		}
		auth, cancel := context.WithTimeout(r.Context(), managementwire.RPCTimeout)
		person, err := g.authenticate(r.WithContext(auth))
		cancel()
		if err != nil {
			http.Error(w, "人员服务暂不可用", 503)
			return
		}
		if person.name == "" {
			http.Error(w, "请登录", 401)
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), personKey{}, person))
	}
	g.mux.ServeHTTP(w, r)
}

type session struct {
	User    string
	Expires int64
	Binding string `json:",omitempty"`
}

func (g *gateway) mac(data string, a account) string {
	h := hmac.New(sha256.New, []byte(g.SessionKey))
	if a.Revision > 1 {
		io.WriteString(h, strconv.FormatInt(a.Revision, 10)+".")
	}
	io.WriteString(h, a.Digest+"."+data)
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

func secureCookie(r *http.Request) bool {
	// Local development uses loopback HTTP. Public hostnames require HTTPS.
	host := r.URL.Hostname()
	if host == "" {
		u := url.URL{Host: r.Host}
		host = u.Hostname()
	}
	return r.TLS != nil || !loopbackHost(host)
}

func loopbackHost(host string) bool {
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

func (g *gateway) cookie(w http.ResponseWriter, r *http.Request, value string, age int) {
	http.SetCookie(w, &http.Cookie{Name: "iot_console", Path: "/console/", Value: value, MaxAge: age, HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: secureCookie(r)})
}

type personKey struct{}
type person struct {
	name string
	account
}

func current(r *http.Request) person { return r.Context().Value(personKey{}).(person) }
func (g *gateway) authenticate(r *http.Request) (person, error) {
	c, err := r.Cookie("iot_console")
	if err != nil {
		return person{}, nil
	}
	data, sig, ok := strings.Cut(c.Value, ".")
	b, err := base64.RawURLEncoding.DecodeString(data)
	var claim session
	if !ok || err != nil || json.Unmarshal(b, &claim) != nil || claim.Expires <= time.Now().Unix() {
		return person{}, nil
	}
	a, err := g.lookup(r.Context(), claim.User)
	if err != nil {
		return person{}, err
	}
	if a.Disabled || !hmac.Equal([]byte(sig), []byte(g.mac(data, a))) {
		return person{}, nil
	}
	if claim.Binding != "" {
		if g.sso == nil || a.Email == "" || claim.Binding != g.sso.binding(a.Email) {
			return person{}, nil
		}
	} else if a.Digest == "" {
		return person{}, nil
	}
	return person{claim.User, a}, nil
}

func (g *gateway) login(w http.ResponseWriter, r *http.Request) {
	var in struct{ User, Key string }
	if contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, 4096), &in) != nil {
		http.Error(w, "登录请求无效", 400)
		return
	}
	a, err := g.lookup(r.Context(), in.User)
	if err != nil {
		http.Error(w, "人员服务暂不可用", 503)
		return
	}
	sum := sha256.Sum256([]byte(in.Key))
	digest, _ := hex.DecodeString(a.Digest)
	if a.Disabled || len(in.Key) < 32 || !hmac.Equal(sum[:], digest) {
		http.Error(w, "账号或访问密钥有误", 401)
		return
	}
	if g.sso != nil {
		setFlowCookie(w, r, "", -1)
	}
	g.issueSession(w, r, in.User, a, "")
	w.WriteHeader(204)
}

func (g *gateway) issueSession(w http.ResponseWriter, r *http.Request, name string, a account, binding string) {
	const age = 8 * 60 * 60
	payload, _ := json.Marshal(session{User: name, Expires: time.Now().Unix() + age, Binding: binding})
	data := base64.RawURLEncoding.EncodeToString(payload)
	g.cookie(w, r, data+"."+g.mac(data, a), age)
}

func (g *gateway) registerCommandDiagnosis() {
	handle := g.boundedRoute(auditRule{action: "command.diagnose"}, g.diagnoseCommand, agentWriteTimeout)
	g.mux.HandleFunc("POST /console/api/tenants/{tenant}/commands/{command}/diagnoses", handle)
}

func (g *gateway) diagnoseCommand(w http.ResponseWriter, r *http.Request) {
	tenant, command := r.PathValue("tenant"), r.PathValue("command")
	if !current(r).Tenants[tenant].Can("command:diagnose") {
		http.Error(w, "没有此操作权限", 403)
		return
	}
	if !g.commandDiagnosisAvailable(g.Tenants[tenant]) {
		http.Error(w, "尚未配置运维 Agent 的租户诊断凭据", http.StatusServiceUnavailable)
		return
	}
	if !contracts.IsValidTopicPart(command) {
		http.Error(w, "标识无效", 400)
		return
	}
	path := "/api/v1/tenants/" + url.PathEscape(tenant) + "/commands/" + url.PathEscape(command) + "/diagnoses"
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, g.agent+path, http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		http.Error(w, "请求无效", 400)
		return
	}
	req.Header.Set("Authorization", "Bearer "+g.Tenants[tenant].Operator)
	req.Header.Set("Accept-Language", consoleLanguage(r))
	req.Header.Set("Content-Type", "application/json")
	g.forwardAgent(w, req)
}

func (g *gateway) platformOps(w http.ResponseWriter, r *http.Request) {
	actor := current(r)
	if !actor.PlatformAlerts {
		http.Error(w, "需要平台告警权限", 403)
		return
	}
	if !extendAgentDeadline(w) {
		return
	}
	path := "/api/v1/alerts"
	if r.URL.Path == "/console/api/monitoring" {
		path = "/api/v1/monitoring"
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, g.agent+path, nil)
	if err != nil {
		http.Error(w, "请求无效", 400)
		return
	}
	req.Header.Set("Authorization", "Bearer "+g.AlertToken)
	req.Header.Set("Accept-Language", consoleLanguage(r))
	req.Header.Set("Content-Type", "application/json")
	g.forwardAgent(w, req)
}

func (g *gateway) callAgent(request *http.Request) (*http.Response, error) {
	resp, err := g.client.Do(request)
	if err != nil {
		return nil, errors.New("运维 Agent暂不可用")
	}
	if resp.StatusCode == http.StatusUnauthorized {
		resp.Body.Close()
		return nil, errors.New("运维 Agent凭据配置无效")
	}
	return resp, nil
}

func (g *gateway) forwardAgent(w http.ResponseWriter, request *http.Request) {
	resp, err := g.callAgent(request)
	if err != nil {
		http.Error(w, err.Error(), 502)
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, io.LimitReader(resp.Body, 2<<20))
}

// Allow the full agent budget on the underlying connection.
func extendAgentDeadline(w http.ResponseWriter) bool {
	return extendWriteDeadline(w, agentWriteTimeout)
}

func extendWriteDeadline(w http.ResponseWriter, timeout time.Duration) bool {
	err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(timeout))
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		http.Error(w, "无法设置响应期限", http.StatusInternalServerError)
		return false
	}
	return true
}

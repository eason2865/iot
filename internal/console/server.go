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
	"google.golang.org/grpc"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/zeromicro/go-zero/rest/httpx"
	"iot/internal/contracts"
	"iot/internal/observability"
	"iot/internal/platform"
	corev1 "iot/proto/core/v1"
)

//go:embed all:static
var assets embed.FS

type Grant struct {
	RegisterDevices bool `json:"registerDevices,omitempty"`
	Write           bool `json:"write"`
	Diagnose        bool `json:"diagnose"`
}
type Access struct {
	ManageUsers    bool `json:"manageUsers,omitempty"`
	Audit          bool `json:"audit,omitempty"`
	Disabled       bool `json:"disabled,omitempty"`
	PlatformAlerts bool `json:"platformAlerts,omitempty"`

	Tenants map[string]Grant `json:"tenants"`
}
type account struct {
	Access
	Digest   string `json:"keyHash"`
	Revision int64  `json:"-"`
}
type credential struct {
	Management string `json:"management"`
	Operator   string `json:"operator"`
}
type config struct {
	AlertToken string                `json:"alertToken,omitempty"`
	GrafanaURL string                `json:"grafanaURL,omitempty"`
	SessionKey string                `json:"sessionKey"`
	Users      map[string]account    `json:"users"`
	Tenants    map[string]credential `json:"tenants"`
}
type gateway struct {
	uploadOrigin string
	ota          corev1.OTAServiceClient
	httpx.Router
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
const agentWriteTimeout = agentRequestTimeout + 5*time.Second

func Wrap(router httpx.Router, raw, agent string, tokens map[string]string, db *sql.DB, conn grpc.ClientConnInterface, metrics *platform.Metrics) (httpx.Router, error) {
	g := &gateway{Router: router, db: db, mux: http.NewServeMux(), agent: strings.TrimRight(agent, "/"), client: &http.Client{Timeout: agentRequestTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if raw != "" {
		var err error
		g.uploadOrigin, err = otaUploadOrigin(os.Getenv("OTA_UPLOAD_ORIGIN"))
		if err != nil {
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
		if g.GrafanaURL != "" {
			u, err := url.Parse(g.GrafanaURL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil {
				return nil, errors.New("invalid console Grafana URL")
			}
		}
		for tenant, c := range g.Tenants {
			if !contracts.IsValidTenantID(tenant) || tenant == "." || tenant == ".." || tokens[c.Management] != tenant {
				return nil, errors.New("console requires a registered management token per tenant")
			}
		}
		for name, a := range g.Users {
			if db == nil && (a.ManageUsers || a.Audit || a.Disabled) {
				return nil, errors.New("managed console accounts require CONSOLE_DB_DSN")
			}
			digest, err := hex.DecodeString(a.Digest)
			if name == "" || err != nil || len(digest) != sha256.Size || len(a.Tenants) == 0 {
				return nil, errors.New("invalid console account")
			}
			if a.PlatformAlerts && (len(g.AlertToken) < 32 || g.agent == "") {
				return nil, errors.New("platform alert access requires an agent credential")
			}
			for t, grant := range a.Tenants {
				c, ok := g.Tenants[t]
				if !ok || (grant.Diagnose && (c.Operator == "" || g.agent == "")) {
					return nil, errors.New("invalid console tenant grant")
				}
			}
		}
	}
	if db != nil {
		if err := g.bootstrapAccounts(); err != nil {
			return nil, err
		}
		g.mux.HandleFunc("GET /console/api/accounts", g.listAccounts)
		g.mux.HandleFunc("POST /console/api/accounts", g.audited("account.create", g.changeAccount))
		g.mux.HandleFunc("PUT /console/api/accounts/{user}", g.audited("account.update", g.changeAccount))
		g.mux.HandleFunc("GET /console/api/audit-events", g.listAudit)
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
	g.mux.HandleFunc("POST /console/api/session", g.login)
	g.mux.HandleFunc("DELETE /console/api/session", func(w http.ResponseWriter, r *http.Request) { g.cookie(w, r, "", -1); w.WriteHeader(204) })
	g.mux.HandleFunc("GET /console/api/session", func(w http.ResponseWriter, r *http.Request) {
		a := current(r)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"user": a.name, "tenants": a.Tenants, "grafanaURL": g.GrafanaURL, "platformAlerts": a.PlatformAlerts, "manageUsers": a.ManageUsers, "audit": a.Audit, "fleet": g.fleet != nil, "deviceAccess": g.access != nil, "otaUploadOrigin": g.uploadOrigin})
	})
	g.mux.HandleFunc("GET /console/api/monitoring", g.platformOps)
	g.mux.HandleFunc("GET /console/api/alerts", g.platformOps)
	alertHandler := http.HandlerFunc(g.alertConversation)
	if db != nil {
		alertHandler = g.audited("alert.question", alertHandler)
	}
	g.mux.HandleFunc("POST /console/api/tenants/{tenant}/alerts/{id}/messages", func(w http.ResponseWriter, r *http.Request) {
		if !alertAccess(w, r) || !extendAgentDeadline(w) {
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
	commandHandler := metrics.ManagementWriteHandler(g.createDeviceCommand)
	loggedCommand := platform.SafeHTTPLoggingMiddleware(metrics.HTTPMiddleware()(commandHandler))
	tracedCommand := platform.SafeHTTPTracingMiddleware("management-api")(observability.RequestIDHTTPMiddleware(loggedCommand))
	handleCommand := tracedCommand.ServeHTTP
	if db != nil {
		handleCommand = g.audited("command.create", handleCommand)
	}
	g.mux.HandleFunc("POST /console/api/tenants/{tenant}/devices/{device}/commands", handleCommand)
	for _, route := range []string{"GET /overview", "POST /devices", "GET /devices", "GET /devices/{device}", "GET /devices/{device}/status", "GET /devices/{device}/telemetry", "GET /devices/{device}/commands", "GET /commands", "GET /commands/{command}"} {
		method, suffix, _ := strings.Cut(route, " ")
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { g.resource(w, r, suffix) })
		if method == "POST" && db != nil {
			handler = g.audited("device.register", handler)
		}
		g.mux.HandleFunc(method+" /console/api/tenants/{tenant}"+suffix, handler)
	}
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
		g.deviceMux.ServeHTTP(w, r)
		return
	}
	if r.URL.Path != "/console" && !strings.HasPrefix(r.URL.Path, "/console/") {
		g.Router.ServeHTTP(w, r)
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
	if strings.HasPrefix(r.URL.Path, "/console/api/") && !(r.URL.Path == "/console/api/session" && (r.Method == "POST" || r.Method == "DELETE")) {
		person, err := g.authenticate(r)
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
}

func (g *gateway) mac(data string, a account) string {
	h := hmac.New(sha256.New, []byte(g.SessionKey))
	if a.Revision > 1 {
		io.WriteString(h, strconv.FormatInt(a.Revision, 10)+".")
	}
	io.WriteString(h, a.Digest+"."+data)
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

func (g *gateway) cookie(w http.ResponseWriter, r *http.Request, value string, age int) {
	// Local development uses loopback HTTP. Public hostnames require HTTPS.
	host := r.URL.Hostname()
	if host == "" {
		u := url.URL{Host: r.Host}
		host = u.Hostname()
	}
	http.SetCookie(w, &http.Cookie{Name: "iot_console", Path: "/console/", Value: value, MaxAge: age, HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: r.TLS != nil || (host != "localhost" && host != "127.0.0.1" && host != "::1")})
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
	if a.Digest == "" || a.Disabled || !hmac.Equal([]byte(sig), []byte(g.mac(data, a))) {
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
	const age = 8 * 60 * 60
	payload, _ := json.Marshal(session{in.User, time.Now().Unix() + age})
	data := base64.RawURLEncoding.EncodeToString(payload)
	g.cookie(w, r, data+"."+g.mac(data, a), age)
	w.WriteHeader(204)
}

func (g *gateway) registerCommandDiagnosis() {
	const suffix = "/commands/{command}/diagnoses"
	handle := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { g.resource(w, r, suffix) })
	if g.db != nil {
		handle = g.audited("command.diagnose", handle)
	}
	g.mux.HandleFunc("POST /console/api/tenants/{tenant}"+suffix, func(w http.ResponseWriter, r *http.Request) {
		if extendAgentDeadline(w) {
			handle(w, r)
		}
	})
}

func (g *gateway) resource(w http.ResponseWriter, r *http.Request, suffix string) {
	actor := current(r)
	tenant := r.PathValue("tenant")
	grant, ok := actor.Tenants[tenant]
	diagnosis := strings.HasSuffix(suffix, "/diagnoses")
	register := r.Method == "POST" && suffix == "/devices"
	if !ok || (register && !grant.RegisterDevices) || (diagnosis && !grant.Diagnose) {
		http.Error(w, "没有此操作权限", 403)
		return
	}
	for _, key := range []string{"device", "command"} {
		if !strings.Contains(suffix, "{"+key+"}") {
			continue
		}
		id := r.PathValue(key)
		if !contracts.IsValidTopicPart(id) || id == "." || id == ".." {
			http.Error(w, "标识无效", 400)
			return
		}
		suffix = strings.Replace(suffix, "{"+key+"}", url.PathEscape(id), 1)
	}
	path := "/api/v1/tenants/" + url.PathEscape(tenant) + suffix
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	target := path
	token := g.Tenants[tenant].Management
	if diagnosis {
		target = g.agent + path
		token = g.Tenants[tenant].Operator
	}
	request, err := http.NewRequestWithContext(r.Context(), r.Method, target, http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		http.Error(w, "请求无效", 400)
		return
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	if diagnosis {
		g.forwardAgent(w, request)
		return
	}
	request.RequestURI = request.URL.RequestURI()
	g.Router.ServeHTTP(w, request)
}

func (g *gateway) platformOps(w http.ResponseWriter, r *http.Request) {
	actor := current(r)
	if !actor.PlatformAlerts {
		http.Error(w, "需要平台告警权限", 403)
		return
	}
	if r.Method == http.MethodGet && !extendAgentDeadline(w) {
		return
	}
	path := "/api/v1/alerts"
	if r.URL.Path == "/console/api/monitoring" {
		path = "/api/v1/monitoring"
	}
	if r.Method == http.MethodPost {
		id := r.PathValue("id")
		if _, err := hex.DecodeString(id); err != nil || len(id) != 64 {
			http.Error(w, "告警标识无效", 400)
			return
		}
		path += "/" + id + "/messages"
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, g.agent+path, http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		http.Error(w, "请求无效", 400)
		return
	}
	req.Header.Set("Authorization", "Bearer "+g.AlertToken)
	req.Header.Set("Content-Type", "application/json")
	g.forwardAgent(w, req)
}

func (g *gateway) forwardAgent(w http.ResponseWriter, request *http.Request) {
	resp, err := g.client.Do(request)
	if err != nil {
		http.Error(w, "运维 Agent暂不可用", 502)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode == 401 {
		http.Error(w, "运维 Agent凭据配置无效", 502)
		return
	}
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, io.LimitReader(resp.Body, 2<<20))
}

// Extend the socket deadline before the audit handler buffers the reply.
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

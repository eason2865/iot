// Package console serves the browser application and its tenant-scoped session API.
package console

import (
	"crypto/hmac"
	"crypto/sha256"
	"embed"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"time"

	"github.com/zeromicro/go-zero/rest/httpx"
	"iot/internal/contracts"
)

//go:embed all:static
var assets embed.FS

type Grant struct {
	RegisterDevices bool `json:"registerDevices,omitempty"`
	Write           bool `json:"write"`
	Diagnose        bool `json:"diagnose"`
}
type account struct {
	PlatformAlerts bool             `json:"platformAlerts,omitempty"`
	Digest         string           `json:"keyHash"`
	Tenants        map[string]Grant `json:"tenants"`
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
	httpx.Router
	config
	mux    *http.ServeMux
	agent  string
	client *http.Client
}

func Wrap(router httpx.Router, raw, agent string, tokens map[string]string) (httpx.Router, error) {
	g := &gateway{Router: router, mux: http.NewServeMux(), agent: strings.TrimRight(agent, "/"), client: &http.Client{Timeout: 55 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if raw != "" {
		if err := contracts.DecodeRequestJSON(strings.NewReader(raw), &g.config); err != nil || len(g.SessionKey) < 32 || len(g.Users) == 0 {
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
		a := g.actor(r)
		if a == "" {
			http.Error(w, "请登录", 401)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"user": a, "tenants": g.Users[a].Tenants, "grafanaURL": g.GrafanaURL, "platformAlerts": g.Users[a].PlatformAlerts})
	})
	g.mux.HandleFunc("GET /console/api/monitoring", g.platformOps)
	g.mux.HandleFunc("GET /console/api/alerts", g.platformOps)
	g.mux.HandleFunc("POST /console/api/alerts/{id}/messages", g.platformOps)
	for _, route := range []string{"GET /overview", "POST /devices", "GET /devices", "GET /devices/{device}", "GET /devices/{device}/status", "GET /devices/{device}/telemetry", "GET /devices/{device}/commands", "POST /devices/{device}/commands", "GET /commands", "GET /commands/{command}", "POST /commands/{command}/diagnoses"} {
		method, suffix, _ := strings.Cut(route, " ")
		g.mux.HandleFunc(method+" /console/api/tenants/{tenant}"+suffix, func(w http.ResponseWriter, r *http.Request) { g.resource(w, r, suffix) })
	}
	return g, nil
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/console" && !strings.HasPrefix(r.URL.Path, "/console/") {
		g.Router.ServeHTTP(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.Method != "GET" && r.Method != "HEAD" && (r.Header.Get("X-Console-Request") != "1" || r.Header.Get("Sec-Fetch-Site") == "cross-site") {
		http.Error(w, "请求来源无效", 403)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/console/api/") && len(g.Users) == 0 {
		http.Error(w, "控制台尚未配置人员账号", 503)
		return
	}
	g.mux.ServeHTTP(w, r)
}

type session struct {
	User    string
	Expires int64
}

func (g *gateway) mac(data, user string) string {
	h := hmac.New(sha256.New, []byte(g.SessionKey))
	io.WriteString(h, g.Users[user].Digest+"."+data)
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

func (g *gateway) actor(r *http.Request) string {
	c, err := r.Cookie("iot_console")
	if err != nil {
		return ""
	}
	data, sig, ok := strings.Cut(c.Value, ".")
	b, err := base64.RawURLEncoding.DecodeString(data)
	var s session
	if !ok || err != nil || json.Unmarshal(b, &s) != nil || s.Expires <= time.Now().Unix() || !hmac.Equal([]byte(sig), []byte(g.mac(data, s.User))) {
		return ""
	}
	if _, ok := g.Users[s.User]; !ok {
		return ""
	}
	return s.User
}

func (g *gateway) login(w http.ResponseWriter, r *http.Request) {
	var in struct{ User, Key string }
	if contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, 4096), &in) != nil {
		http.Error(w, "登录请求无效", 400)
		return
	}
	a := g.Users[in.User]
	sum := sha256.Sum256([]byte(in.Key))
	digest, _ := hex.DecodeString(a.Digest)
	if len(in.Key) < 32 || !hmac.Equal(sum[:], digest) {
		http.Error(w, "账号或访问密钥有误", 401)
		return
	}
	const age = 8 * 60 * 60
	payload, _ := json.Marshal(session{in.User, time.Now().Unix() + age})
	data := base64.RawURLEncoding.EncodeToString(payload)
	g.cookie(w, r, data+"."+g.mac(data, in.User), age)
	w.WriteHeader(204)
}

func (g *gateway) resource(w http.ResponseWriter, r *http.Request, suffix string) {
	actor := g.actor(r)
	if actor == "" {
		http.Error(w, "请重新登录", 401)
		return
	}
	tenant := r.PathValue("tenant")
	grant, ok := g.Users[actor].Tenants[tenant]
	diagnosis := strings.HasSuffix(suffix, "/diagnoses")
	register := r.Method == "POST" && suffix == "/devices"
	write := r.Method == "POST" && !diagnosis && !register
	if !ok || (register && !grant.RegisterDevices) || (write && !grant.Write) || (diagnosis && !grant.Diagnose) {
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
	if write {
		key := r.Header.Get("Idempotency-Key")
		if key == "" {
			http.Error(w, "缺少命令请求标识", 400)
			return
		}
		request.Header.Set("Idempotency-Key", key)
	}
	if diagnosis {
		g.forwardAgent(w, request)
		return
	}
	request.RequestURI = request.URL.RequestURI()
	if !write {
		g.Router.ServeHTTP(w, request)
		return
	}
	result := httptest.NewRecorder()
	g.Router.ServeHTTP(result, request)
	var cmd struct{ ID string }
	json.Unmarshal(result.Body.Bytes(), &cmd)
	log.Printf("console command user=%q tenant=%q device=%q command=%q status=%d", actor, tenant, r.PathValue("device"), cmd.ID, result.Code)
	w.Header().Set("Content-Type", result.Header().Get("Content-Type"))
	w.WriteHeader(result.Code)
	w.Write(result.Body.Bytes())
}

func (g *gateway) platformOps(w http.ResponseWriter, r *http.Request) {
	actor := g.actor(r)
	if actor == "" {
		http.Error(w, "请重新登录", 401)
		return
	}
	if !g.Users[actor].PlatformAlerts {
		http.Error(w, "需要平台告警权限", 403)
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

// Package opsagent diagnoses tenant commands without changing their state.
// For platform alerts it persists jobs and evidence, optionally requests model
// advice and delivers supplementary reports to configured channels.
package opsagent

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"iot/internal/contracts"
	"iot/internal/runtimeconfig"
)

type tenantAccess struct {
	OperatorToken   string `json:"operatorToken"`
	ManagementToken string `json:"managementToken"`
}

type Server struct {
	alerts        *alertQueue
	tenants       map[string]tenantAccess
	management    string
	prometheus    string
	tempo         string
	languageModel runtimeconfig.ModelEndpoint
	client        *http.Client
	slots         chan struct{}
}

func FromEnv() (*Server, error) {
	model, err := runtimeconfig.LanguageModel()
	if err != nil {
		return nil, err
	}
	s := &Server{
		management:    os.Getenv("OPS_MANAGEMENT_URL"),
		prometheus:    os.Getenv("OPS_PROMETHEUS_URL"),
		tempo:         os.Getenv("OPS_TEMPO_URL"),
		languageModel: model,
		slots:         make(chan struct{}, 8),
		client:        &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	if s.management == "" {
		s.management = "http://management-api:8080"
	}
	for _, raw := range []string{s.management, s.prometheus, s.tempo} {
		if raw == "" {
			continue
		}
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return nil, errors.New("invalid ops-agent upstream URL")
		}
	}
	if raw := os.Getenv("OPS_TENANTS"); raw != "" {
		if err := contracts.DecodeRequestJSON(strings.NewReader(raw), &s.tenants); err != nil || len(s.tenants) == 0 {
			return nil, errors.New("OPS_TENANTS must contain tenant credentials")
		}
	}
	used := map[string]bool{}
	for id, keys := range s.tenants {
		if !contracts.IsValidTenantID(id) {
			return nil, errors.New("invalid OPS_TENANTS tenant")
		}
		for _, key := range []string{keys.OperatorToken, keys.ManagementToken} {
			if key == "" || strings.ContainsAny(key, " \t\r\n") || used[key] {
				return nil, errors.New("OPS_TENANTS requires distinct nonempty bearer credentials")
			}
			used[key] = true
		}
	}
	s.alerts, err = newAlertQueue(s)
	if err != nil {
		return nil, err
	}
	if len(s.tenants) == 0 && s.alerts == nil {
		return nil, errors.New("configure OPS_TENANTS or alert analysis")
	}
	return s, nil
}

type command struct {
	ID            string                  `json:"id"`
	Tenant        string                  `json:"tenantId"`
	TimeoutReason string                  `json:"timeoutReason,omitempty"`
	Status        contracts.CommandStatus `json:"status"`
	Created       time.Time               `json:"createdAt"`
	Updated       time.Time               `json:"updatedAt"`
}

type report struct {
	Command     command         `json:"command"`
	Finding     string          `json:"finding"`
	Metrics     metricsEvidence `json:"metrics"`
	Trace       traceEvidence   `json:"trace"`
	ModelStatus string          `json:"modelStatus"`
	ModelAdvice string          `json:"modelAdvice,omitempty"`
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", s.ready)
	if len(s.tenants) > 0 {
		mux.HandleFunc("POST /api/v1/tenants/{tenant}/commands/{id}/diagnoses", s.diagnose)
	}
	if s.alerts != nil {
		mux.HandleFunc("GET /metrics", s.alerts.metrics)
		mux.HandleFunc("POST /api/v1/webhooks/grafana", s.alerts.receive)
		if s.alerts.consoleToken != "" {
			mux.HandleFunc("GET /api/v1/monitoring", s.authorizeAlerts(s.monitoring))
			mux.HandleFunc("POST /api/v1/fleet/analyses", s.authorizeAlerts(s.analyzeDeviceAlarm))
			mux.HandleFunc("GET /api/v1/alerts", s.authorizeAlerts(s.listAlerts))
			mux.HandleFunc("GET /api/v1/alerts/{id}/scope", s.authorizeAlerts(s.alertScope))
			mux.HandleFunc("POST /api/v1/alerts/{id}/messages", s.authorizeAlerts(s.answerAlert))
		}
	}
	return withLanguage(mux)
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	if s.alerts != nil {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if _, err := s.alerts.db.ExecContext(ctx, "SELECT event_id,event_at, jsonb_typeof(report), delivery_unknown, channel_count, pending_channels FROM ops_alert_jobs LIMIT 0"); err != nil {
			http.Error(w, "alert queue unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) diagnose(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	tenant, id := r.PathValue("tenant"), r.PathValue("id")
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	keys := s.tenants[tenant]
	if !ok || token == "" || len(r.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare([]byte(token), []byte(keys.OperatorToken)) != 1 {
		http.Error(w, "invalid tenant credentials", http.StatusUnauthorized)
		return
	}
	if r.URL.RawQuery != "" || contracts.ValidateCommandID(id) != nil {
		http.Error(w, "invalid diagnosis parameters", 400)
		return
	}
	var input struct {
		Question string `json:"question"`
	}
	if r.Body != nil && r.ContentLength != 0 {
		if err := contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, 8192), &input); err != nil || utf8.RuneCountInString(input.Question) > 512 {
			http.Error(w, "invalid diagnosis request", 400)
			return
		}
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		http.Error(w, "agent busy", 429)
		return
	}
	path := "/api/v1/tenants/" + url.PathEscape(tenant) + "/commands/" + url.PathEscape(id)
	var out report
	status, err := s.fetch(r.Context(), http.MethodGet, s.management, path, keys.ManagementToken, nil, &out.Command, 4*time.Second)
	if status == 404 {
		http.Error(w, "command not found", 404)
		return
	}
	if err != nil || out.Command.ID != id || out.Command.Tenant != tenant || out.Command.Created.IsZero() || out.Command.Updated.IsZero() {
		http.Error(w, "command lookup unavailable", 502)
		return
	}
	out.Finding = findings[out.Command.Status]
	if out.Command.Status == contracts.CommandStatusTimeout {
		switch out.Command.TimeoutReason {
		case "delivery_unknown":
			out.Finding = "投递结果未知。平台已分配投递租约，未记录 MQTT 发布确认。请核对设备实际状态和迟到回执。"
		case "ack_deadline_elapsed":
			out.Finding = "平台已记录 MQTT 发布确认，未在回执期限内收到设备结果。请检查设备执行记录和迟到回执。"
		}
	}
	if english(r.Context()) {
		out.Finding = englishFindings[out.Command.Status]
		if out.Command.Status == contracts.CommandStatusTimeout {
			switch out.Command.TimeoutReason {
			case "delivery_unknown":
				out.Finding = "Delivery unknown. A lease was acquired but there is no MQTT confirmation. Check the device and late responses."
			case "ack_deadline_elapsed":
				out.Finding = "MQTT publication confirmed. No device result before the deadline. Check execution and late responses."
			}
		}
	}
	if out.Finding == "" {
		http.Error(w, "unknown command state", 502)
		return
	}
	// A successful, tenant-bound command lookup gates both infrastructure tools.
	metrics := make(chan metricsEvidence, 1)
	go func() { metrics <- s.metrics(r.Context(), out.Command.Updated) }()
	out.Trace = s.trace(r.Context(), out.Command)
	out.Metrics = <-metrics
	out.ModelStatus, out.ModelAdvice = s.advice(r.Context(), input.Question, out)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

var findings = map[contracts.CommandStatus]string{
	contracts.CommandStatusCreated:   "命令已创建，平台尚未记录 Kafka 发布成功。",
	contracts.CommandStatusPublished: "平台已记录 Kafka 发布，尚未记录 MQTT 下发确认。",
	contracts.CommandStatusSent:      "平台已记录 MQTT 下发，正在等待设备回执。",
	contracts.CommandStatusAcked:     "平台已持久化设备成功回执。",
	contracts.CommandStatusFailed:    "命令已失败。可结合回执或派发阶段的追踪区分失败来源。",
	contracts.CommandStatusExpired:   "下发有效期内未取得投递租约，平台已停止派发。",
	contracts.CommandStatusTimeout:   "命令已超时。请核对 MQTT 下发确认和设备回执记录；仅凭超时状态无法确定设备是否收到命令。",
}

func (s *Server) fetch(ctx context.Context, method, base, path, token string, body []byte, dest any, timeout time.Duration) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	target := base
	if path != "" {
		target = strings.TrimRight(base, "/") + path
	}
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if dest == nil && res.StatusCode >= 200 && res.StatusCode < 300 {
		return res.StatusCode, nil
	}
	if res.StatusCode != http.StatusOK {
		return res.StatusCode, errors.New("upstream request failed")
	}
	const limit = 2 << 20
	b, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil || len(b) > limit {
		return res.StatusCode, errors.New("invalid upstream response")
	}
	return res.StatusCode, json.Unmarshal(b, dest)
}

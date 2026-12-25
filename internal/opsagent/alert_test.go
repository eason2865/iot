package opsagent

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func queueTestDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("IOT_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOT_POSTGRES_TEST_DSN for durable webhook tests")
	}
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	schema := fmt.Sprintf("ops_alert_test_%d", time.Now().UnixNano())
	if _, err = admin.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Exec("DROP SCHEMA " + schema + " CASCADE") })
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	args := u.Query()
	args.Set("search_path", schema)
	u.RawQuery = args.Encode()
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ddl, err := os.ReadFile("../../deploy/ops-agent/alert-queue.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(string(ddl)); err != nil {
		t.Fatal(err)
	}
	return u.String()
}

func postGrafanaAlert(s *Server, token, body string) int {
	w := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/api/v1/webhooks/grafana", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	s.Handler().ServeHTTP(w, r)
	return w.Code
}

func TestGrafanaSupplement(t *testing.T) {
	dsn := queueTestDSN(t)
	var prom, tempo, model, notify atomic.Int32
	modelStarted := make(chan struct{}, 1)
	releaseModel := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/query":
			wantTime := "2026-11-27T08:00:00Z"
			if prom.Add(1) == 2 {
				wantTime = "2026-11-27T08:30:00Z"
			}
			if r.URL.Query().Get("time") != wantTime || r.URL.Query().Get("query") != `sum(rate(iot_dlq_publish_total{job="device-worker",result="error",stage="command.ack"}[5m]))` {
				t.Error(r.URL.Query())
			}
			io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"2.5"]}]}}`)
		case "/api/search":
			start, end := "1795766100", "1795766400"
			if tempo.Add(1) == 2 {
				start, end = "1795767900", "1795768200"
			}
			if r.URL.Query().Get("q") != `{ resource.service.name = "device-worker" && status = error }` || r.URL.Query().Get("start") != start || r.URL.Query().Get("end") != end {
				t.Error(r.URL.Query())
			}
			w.WriteHeader(503)
		case "/chat/completions":
			model.Add(1)
			data, _ := io.ReadAll(r.Body)
			if strings.Contains(string(data), "private-label") || strings.Contains(string(data), "secret-access") {
				t.Error("raw webhook or credentials leaked")
			}
			modelStarted <- struct{}{}
			<-releaseModel
			w.WriteHeader(503)
		case "/robot":
			n := notify.Add(1)
			b, _ := io.ReadAll(r.Body)
			stamp := r.URL.Query().Get("timestamp")
			mac := hmac.New(sha256.New, []byte("sign-key"))
			fmt.Fprint(mac, stamp+"\nsign-key")
			if r.URL.Query().Get("sign") != base64.StdEncoding.EncodeToString(mac.Sum(nil)) || r.URL.Query().Get("access_token") != "secret-access" {
				t.Error("invalid signature or missing access token")
			}
			if !strings.Contains(string(b), "2.5 次/秒") || !strings.Contains(string(b), "暂不可用") || strings.Contains(string(b), "private-label") {
				t.Error("invalid supplement", string(b))
			}
			if n == 3 && !strings.Contains(string(b), "补充分析 · 恢复") {
				t.Error("missing recovery notification")
			}
			if n == 1 {
				io.WriteString(w, `{"errcode":310000}`)
			} else {
				io.WriteString(w, `{"errcode":0}`)
			}
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer up.Close()
	var callbacks atomic.Int32
	var recoveryBody string
	gateway := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := callbacks.Add(1)
		body, _ := io.ReadAll(r.Body)
		var report alertReport
		if err := json.Unmarshal(body, &report); err != nil || len(report.EventID) != 64 || report.Alert.Service != "device-worker" || report.Summary != alertRules["iot-dlq-write-failures"].title || !strings.Contains(report.Analysis, "2.5 次/秒") || strings.Contains(string(body), "private-label") {
			t.Errorf("invalid report: %s", body)
		}
		if r.Method != "POST" || r.URL.Path != "/reports/" || r.Header.Get("Authorization") != "Bearer gateway-key" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("invalid webhook request")
		}
		if n == 2 {
			recoveryBody = string(body)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if n == 3 && (recoveryBody != string(body) || report.Alert.Status != "resolved") {
			t.Error("recovery report changed on retry")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer gateway.Close()
	t.Setenv("OPS_REPORT_WEBHOOK_URL", gateway.URL+"/reports/")
	t.Setenv("OPS_REPORT_WEBHOOK_TOKEN", "gateway-key")
	for k, v := range map[string]string{"OPS_TENANTS": "", "OPS_ALERT_DSN": dsn, "OPS_GRAFANA_TOKEN": "grafana-test", "OPS_DINGTALK_URL": up.URL + "/robot?access_token=secret-access", "OPS_DINGTALK_SECRET": "sign-key", "OPS_PROMETHEUS_URL": up.URL, "OPS_TEMPO_URL": up.URL, "LANGUAGE_MODEL_URL": up.URL, "LANGUAGE_MODEL_NAME": "test"} {
		t.Setenv(k, v)
	}
	newServer := func() *Server {
		s, err := FromEnv()
		if err != nil {
			t.Fatal(err)
		}
		s.client.Transport = gateway.Client().Transport
		t.Cleanup(func() { s.alerts.db.Close() })
		return s
	}
	s := newServer()

	body := `{"alerts":[{"status":"firing","startsAt":"2026-11-27T08:00:00Z","fingerprint":"f1","labels":{"rule_uid":"iot-dlq-write-failures","job":"device-worker","stage":"command.ack","other":"private-label"},"annotations":{"summary":"private-label"}}]}`
	if postGrafanaAlert(s, "wrong", body) != 401 || postGrafanaAlert(s, "grafana-test", strings.Replace(body, "firing", "bad", 1)) != 400 || postGrafanaAlert(s, "grafana-test", strings.Replace(body, "iot-dlq-write-failures", "unrelated", 1)) != 204 {
		t.Fatal("webhook validation failed")
	}
	for _, name := range []string{"DatasourceError", "DatasourceNoData"} {
		synthetic := strings.Replace(body, `"rule_uid":`, `"alertname":"`+name+`","rule_uid":`, 1)
		if postGrafanaAlert(s, "grafana-test", synthetic) != 204 {
			t.Fatal("classified datasource health as a business alert", name)
		}
	}
	if postGrafanaAlert(s, "grafana-test", body) != 202 || model.Load() != 0 {
		t.Fatal("webhook did not enqueue asynchronously")
	}
	// Another replica can pick up the committed event after an intake restart.
	peer := newServer()
	done := make(chan error, 1)
	go func() { _, err := peer.processAlert(context.Background()); done <- err }()
	select {
	case <-modelStarted:
	case <-time.After(5 * time.Second):
		close(releaseModel)
		t.Fatal("model did not start")
	}
	code := postGrafanaAlert(s, "grafana-test", body)
	worked, err := s.processAlert(t.Context())
	close(releaseModel)
	if jobErr := <-done; jobErr != nil {
		t.Fatal(jobErr)
	}
	if code != 202 || worked || err != nil {
		t.Fatalf("duplicate or lease failed: %d %t %v", code, worked, err)
	}
	if _, err = s.alerts.db.Exec("UPDATE ops_alert_jobs SET available_at=now() WHERE finished_at IS NULL"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.processAlert(t.Context()); err != nil {
		t.Fatal(err)
	}
	if postGrafanaAlert(peer, "grafana-test", body) != 202 {
		t.Fatal("repeat failed")
	}
	var delivered bool
	var attempts int
	if err = s.alerts.db.QueryRow("SELECT finished_at IS NOT NULL AND cardinality(pending_channels)=0,attempts FROM ops_alert_jobs").Scan(&delivered, &attempts); err != nil || !delivered || attempts != 2 || model.Load() != 1 || notify.Load() != 2 || callbacks.Load() != 1 || prom.Load() != 1 || tempo.Load() != 1 {
		t.Fatal("delivery state or retry incorrect", err, delivered, attempts)
	}
	recovery := strings.Replace(strings.Replace(body, "firing", "resolved", 1), `"fingerprint"`, `"endsAt":"2026-11-27T08:30:00Z","fingerprint"`, 1)
	if postGrafanaAlert(s, "grafana-test", recovery) != 202 {
		t.Fatal("recovery rejected")
	}
	if worked, err := peer.processAlert(t.Context()); err != nil || !worked || notify.Load() != 3 {
		t.Fatal("recovery delivery failed", err)
	}
	if _, err := s.alerts.db.Exec("UPDATE ops_alert_jobs SET available_at=now() WHERE finished_at IS NULL"); err != nil {
		t.Fatal(err)
	}
	if worked, err := s.processAlert(t.Context()); err != nil || !worked || notify.Load() != 3 || callbacks.Load() != 3 || model.Load() != 2 {
		t.Fatal("webhook retry repeated a successful delivery or analysis", err)
	}
	// Simulate a lost final lease before analysis, or after the peer
	// accepted the request but before its acknowledgement was recorded.
	for _, withReport := range []bool{true, false} {
		if _, err := s.alerts.db.Exec(`UPDATE ops_alert_jobs SET attempts=6,available_at=now()-interval '1 second',
  finished_at=NULL,pending_channels=ARRAY['webhook'],report=CASE WHEN $1 THEN report END
  WHERE event_id=(SELECT min(event_id) FROM ops_alert_jobs)`, withReport); err != nil {
			t.Fatal(err)
		}
		if worked, err := peer.processAlert(t.Context()); err != nil || !worked {
			t.Fatal(worked, err)
		}
		var done bool
		if err := s.alerts.db.QueryRow(`SELECT attempts=6 AND finished_at IS NOT NULL AND delivery_unknown AND pending_channels=ARRAY['webhook']
   FROM ops_alert_jobs ORDER BY event_id LIMIT 1`).Scan(&done); err != nil || !done || callbacks.Load() != 3 || model.Load() != 2 {
			t.Fatal("exhausted job was retried", done, err)
		}
	}
	s.alerts.db.Close()
	if postGrafanaAlert(s, "grafana-test", body) != 503 {
		t.Fatal("acknowledged alert while queue unavailable")
	}
}

func TestShippedRulesMatchAlertTools(t *testing.T) {
	for id, spec := range alertRules {
		b, err := os.ReadFile("../../monitoring/grafana/alerts/" + strings.TrimPrefix(id, "iot-") + ".json")
		if err != nil {
			t.Fatal(err)
		}
		var rule struct {
			Title  string
			Data   []struct{ Model struct{ Expr string } }
			Labels map[string]string
		}
		if err = json.Unmarshal(b, &rule); err != nil || rule.Title != spec.title || rule.Labels["rule_uid"] != id {
			t.Fatal(id, err)
		}
		if spec.unit != "次/秒" {
			query, _ := makeEvent(id, grafanaAlert{}).selectors()
			if len(rule.Data) == 0 || rule.Data[0].Model.Expr != query {
				t.Fatalf("mismatched backlog evidence for %s: %s", id, query)
			}
		}
	}
}

func TestPlatformAlertConversation(t *testing.T) {
	dsn := queueTestDSN(t)
	token := strings.Repeat("c", 32)
	t.Setenv("OPS_ALERT_CONSOLE_TOKEN", token)
	t.Setenv("OPS_ALERT_DSN", dsn)
	t.Setenv("OPS_GRAFANA_TOKEN", "grafana-only")
	t.Setenv("OPS_DINGTALK_URL", "")
	t.Setenv("OPS_DINGTALK_SECRET", "")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/query" {
			io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
			return
		}
		if r.URL.Path != "/chat/completions" {
			t.Errorf("unexpected upstream path %s", r.URL.Path)
		}
		var request struct {
			ResponseFormat map[string]string `json:"response_format"`
		}
		if json.NewDecoder(r.Body).Decode(&request) == nil && request.ResponseFormat["type"] == "json_object" {
			io.WriteString(w, `{"choices":[{"message":{"content":"{\"name\":\"answer\"}"}}]}`)
			return
		}
		io.WriteString(w, `{"choices":[{"message":{"content":"check the worker"}}]}`)
	}))
	defer upstream.Close()
	t.Setenv("OPS_PROMETHEUS_URL", upstream.URL)
	t.Setenv("LANGUAGE_MODEL_URL", upstream.URL)
	t.Setenv("LANGUAGE_MODEL_NAME", "test")
	server, err := FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	defer server.alerts.db.Close()
	payload := `{"alerts":[{"status":"firing","startsAt":"2026-11-27T08:00:00Z","fingerprint":"demo","labels":{"rule_uid":"iot-dlq-writes","job":"device-worker","stage":"telemetry.decode"}}]}`
	if postGrafanaAlert(server, "grafana-only", payload) != 202 {
		t.Fatal("ingest failed")
	}
	pendingList := httptest.NewRecorder()
	server.listAlerts(pendingList, httptest.NewRequest("GET", "/", nil))
	if pendingList.Code != 200 || !strings.Contains(pendingList.Body.String(), `"report":null`) {
		t.Fatal("pending report not listed", pendingList.Body.String())
	}
	if ok, err := server.processAlert(t.Context()); err != nil || !ok {
		t.Fatal("queue did not process event", err)
	}
	var finished bool
	var pending int
	if err = server.alerts.db.QueryRow("SELECT finished_at IS NOT NULL,cardinality(pending_channels) FROM ops_alert_jobs").Scan(&finished, &pending); err != nil || !finished || pending != 0 {
		t.Fatal("incorrect console-only completion", err)
	}
	call := func(method, path, cred, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, "/api/v1/alerts"+path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+cred)
		w := httptest.NewRecorder()
		server.Handler().ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: %d", method, path, w.Code)
		}
		return w
	}
	call("GET", "", "grafana-only", "", 401)
	var resp struct{ Items []consoleAlert }
	if err = json.Unmarshal(call("GET", "", token, "", 200).Body.Bytes(), &resp); err != nil || len(resp.Items) != 1 || resp.Items[0].Service != "device-worker" || resp.Items[0].Delivery != "console" {
		t.Fatal("missing scoped evidence", err)
	}
	var analysis alertAnalysis
	if err := json.Unmarshal(resp.Items[0].Report, &analysis); err != nil || analysis.Advice != "check the worker" || analysis.Evidence.Measure == "" || analysis.Evidence.End.Sub(analysis.Evidence.Start) != 5*time.Minute {
		t.Fatalf("missing structured report: %+v %v", analysis, err)
	}
	for _, state := range []struct {
		pending  string
		finished bool
		delivery string
	}{{"{webhook}", false, "pending"}, {"{webhook}", true, "exhausted"}, {"{}", true, "delivered"}} {
		if _, err := server.alerts.db.Exec("UPDATE ops_alert_jobs SET channel_count=2,pending_channels=$1::text[],finished_at=CASE WHEN $2 THEN now() END", state.pending, state.finished); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(call("GET", "", token, "", 200).Body.Bytes(), &resp); err != nil || len(resp.Items) != 1 || resp.Items[0].Delivery != state.delivery || (state.pending != "{}" && (len(resp.Items[0].Pending) != 1 || resp.Items[0].Pending[0] != "webhook")) {
			t.Fatalf("delivery: %+v %v", resp, err)
		}
	}
	path := "/" + resp.Items[0].ID + "/messages"
	call("POST", path, token, `{"messages":[{"role":"system","content":"x"}]}`, 400)
	valid := `{"messages":[{"role":"user","content":"why?"}]}`
	call("POST", "/"+strings.Repeat("0", 64)+"/messages", token, valid, 404)
	call("POST", path, token, valid, 200)
}

func TestReportWebhookConfiguration(t *testing.T) {
	for _, tc := range []struct {
		endpoint, token string
		valid           bool
	}{
		{"https://gateway.example/reports", "", true},
		{"https://gateway.example/reports", "secret", true},
		{"http://gateway.example/reports", "", false},
		{"https://user:pass@gateway.example/reports", "", false},
		{"https://gateway.example/#ignored", "", false},
		{"", "orphan", false},
		{"https://gateway.example", "invalid\nvalue", false},
	} {
		t.Run(tc.endpoint, func(t *testing.T) {
			t.Setenv("OPS_REPORT_WEBHOOK_URL", tc.endpoint)
			t.Setenv("OPS_REPORT_WEBHOOK_TOKEN", tc.token)
			t.Setenv("OPS_ALERT_DSN", "postgres://localhost/test")
			t.Setenv("OPS_GRAFANA_TOKEN", "grafana")
			t.Setenv("OPS_PROMETHEUS_URL", "http://prometheus")
			t.Setenv("OPS_DINGTALK_URL", "")
			t.Setenv("OPS_ALERT_CONSOLE_TOKEN", "")
			s, err := FromEnv()
			if err == nil {
				defer s.alerts.db.Close()
			}
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v, err=%v", tc.valid, err)
			}
		})
	}
}

func TestQueueReadiness(t *testing.T) {
	server := &Server{}
	check := func(path string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		server.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != want {
			t.Fatalf("%s returned %d, want %d", path, w.Code, want)
		}
	}
	check("/readyz", http.StatusOK)
	db, err := sql.Open("pgx", queueTestDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	server.alerts = &alertQueue{db: db}
	check("/readyz", http.StatusOK)
	if _, err := db.Exec("ALTER TABLE ops_alert_jobs ALTER COLUMN report TYPE text"); err != nil {
		t.Fatal(err)
	}
	check("/readyz", http.StatusServiceUnavailable)
	if _, err := db.Exec("DROP TABLE ops_alert_jobs"); err != nil {
		t.Fatal(err)
	}
	check("/readyz", http.StatusServiceUnavailable)
	check("/healthz", http.StatusOK)
}

func TestBacklogMetricAndDiagnosticServices(t *testing.T) {
	e := makeEvent("iot-tdengine-backlog", grafanaAlert{})
	prom, trace := e.selectors()
	if prom != `max(iot_backlog_oldest_seconds{job="iot-core",queue="tdengine"})` || !strings.Contains(trace, `resource.service.name =~ "device-worker|iot-core"`) {
		t.Fatalf("metric=%s trace=%s", prom, trace)
	}
}

func TestAlertReadyAgeExcludesFutureLeases(t *testing.T) {
	db, err := sql.Open("pgx", queueTestDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := &Server{alerts: &alertQueue{db: db}}
	if _, err = db.Exec(`INSERT INTO ops_alert_jobs(event_id,event,event_at,available_at,channel_count,pending_channels) VALUES ('leased','{}',now()-interval '1 day',now()+interval '1 minute',0,'{}'),('pending','{}',now()-interval '1 hour',now()-interval '12 seconds',0,'{}')`); err != nil {
		t.Fatal(err)
	}
	for _, want := range []float64{12, 0} {
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		var got float64
		lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
		_, err = fmt.Sscanf(lines[len(lines)-1], "iot_ops_alert_ready_age_seconds %f", &got)
		if w.Code != 200 || err != nil || got < want || got > want+3 {
			t.Fatalf("age: %v %s", err, w.Body)
		}
		if _, err = db.Exec("UPDATE ops_alert_jobs SET finished_at=now() WHERE event_id='pending'"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAlertQueueProgressWhileOneReportIsBlocked(t *testing.T) {
	dsn := queueTestDSN(t)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	// A transaction-scoped lock stalls the first report's completion only.
	// Both jobs have an existing report and no external notification channel.
	_, err = db.ExecContext(ctx, `
CREATE FUNCTION block_first() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.event_id='a' AND NEW.finished_at IS NOT NULL THEN
   PERFORM pg_advisory_xact_lock(hashtext(current_schema()));
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stall BEFORE UPDATE ON ops_alert_jobs FOR EACH ROW EXECUTE FUNCTION block_first();
INSERT INTO ops_alert_jobs(event_id,event,event_at,report,channel_count,pending_channels)
 VALUES ('a','{}',now(),'{}',0,'{}'),('b','{}',now(),'{}',0,'{}');`)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtext(current_schema()))"); err != nil {
		t.Fatal(err)
	}
	pool, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{alerts: &alertQueue{db: pool}}
	done := make(chan struct{})
	go func() { defer close(done); s.RunAlerts(ctx) }()
	defer func() { cancel(); <-done }()
	for {
		var ok bool
		err := db.QueryRowContext(ctx, `SELECT count(*)=2 FROM ops_alert_jobs
 WHERE attempts=1 AND (event_id='b')=(finished_at IS NOT NULL)`).Scan(&ok)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

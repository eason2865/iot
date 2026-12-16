package console

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestScopedPodLogs(t *testing.T) {
	at := time.Now().UTC()
	s := alertScope{Service: "device-worker", At: at}
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer pod-token" {
			t.Error("missing token")
		}
		switch r.URL.Path {
		case "/api/v1/namespaces/iot/pods":
			if r.URL.Query().Get("labelSelector") != "app=device-worker" || r.URL.Query().Get("limit") != "4" {
				t.Error("invalid selector")
			}
			fmt.Fprint(w, `{"items":[{"metadata":{"name":"device-worker-01"}}]}`)
		case "/api/v1/namespaces/iot/pods/device-worker-01/log":
			q := r.URL.Query()
			if q.Get("container") != "device-worker" || q.Get("sinceTime") != s.start().Format(time.RFC3339Nano) || q.Get("limitBytes") != "65536" {
				t.Error("unbounded log request")
			}
			for _, stamp := range []time.Time{s.start().Add(-time.Second), at.Add(-time.Second), at.Add(time.Second)} {
				fmt.Fprintf(w, "%s telemetry decode error: unexpected end of JSON input secret=private\n", stamp.Format(time.RFC3339Nano))
			}
		default:
			t.Fatal("unexpected path")
		}
	}))
	defer api.Close()
	logs := podLogs{client: api.Client(), base: api.URL, namespace: "iot", token: func() ([]byte, error) { return []byte("pod-token"), nil }}
	result, err := logs.read(t.Context(), s)
	if err != nil || strings.Count(result, "telemetry decode error") != 1 || strings.Contains(result, "private") || !strings.Contains(result, "unexpected end of JSON input") {
		t.Fatal(result, err)
	}
}

func TestTDengineLogEventsHideRecordDetails(t *testing.T) {
	for _, tc := range []struct{ line, want string }{
		{`2026/12/14 17:00:00 tdengine receipt mark error: msg=private rejection="" err=context deadline exceeded`, "tdengine receipt mark error · context deadline exceeded"},
		{`tdengine receipt mark error: msg=private rejection="timestamp_range" err=private`, "tdengine receipt mark error"},
		{"tdengine write error: msg=private err=connection refused", "tdengine write error · connection refused"},
		{"tdengine compensation scan error: private", "tdengine compensation scan error"},
		{"TDengine initialization pending: private", "TDengine initialization pending"},
	} {
		if got := (alertScope{}).logEvent(tc.line); got != tc.want {
			t.Errorf("logEvent(%q) = %q, want %q", tc.line, got, tc.want)
		}
	}
}

func TestKafkaSetupLogScopeAndRedaction(t *testing.T) {
	scope := alertScope{Service: "iot-pipeline", Rule: "iot-kafka-setup"}
	if strings.Join(scope.services(), ",") != "iot-core,device-worker,telemetry-ingestor" {
		t.Fatal(scope.services())
	}
	scope.Rule = "iot-dlq-writes"
	if len(scope.services()) != 2 {
		t.Fatal("unrelated log scope expanded")
	}
	for _, line := range []string{
		"Kafka setup stopped until configuration is corrected and service restarted: Kafka topic configuration conflict: kafka topic private: replication factor is 1",
		"Kafka setup waiting: private: connection refused",
		"command decode error: private",
	} {
		if event := (alertScope{}).logEvent(line); event == "" || strings.Contains(event, "private") {
			t.Fatal(event)
		}
	}
}

func TestAlertLogsPrioritizeFailuresAcrossServices(t *testing.T) {
	s := alertScope{Service: "iot-pipeline", Rule: "iot-kafka-setup", At: time.Now().UTC()}
	stamp := s.At.Format(time.RFC3339Nano)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/pods") {
			svc := strings.TrimPrefix(r.URL.Query().Get("labelSelector"), "app=")
			fmt.Fprintf(w, `{"items":[{"metadata":{"name":"%s-01"}}]}`, svc)
			return
		}
		switch r.URL.Query().Get("container") {
		case "iot-core":
			for range 45 {
				fmt.Fprintf(w, "%s {\"status\":200}\n", stamp)
			}
		case "device-worker":
			fmt.Fprintf(w, "%s Kafka setup waiting: private: connection refused\n", stamp)
			fmt.Fprintf(w, "%s tdengine receipt mark error: private\n", stamp)
		}
	}))
	defer api.Close()
	logs := podLogs{client: api.Client(), base: api.URL, namespace: "iot", token: func() ([]byte, error) { return []byte("token"), nil }}
	result, err := logs.read(t.Context(), s)
	if err != nil || !strings.Contains(result, "device-worker-01  Kafka setup waiting") || strings.Contains(result, "private") || strings.Count(result, "HTTP 200") != 39 {
		t.Fatal(result, err)
	}
	s.Service, s.Rule = "iot-core", "iot-tdengine-backlog"
	result, err = logs.read(t.Context(), s)
	if err != nil || !strings.Contains(result, "device-worker-01  tdengine receipt mark error") || strings.Contains(result, "private") {
		t.Fatal(result, err)
	}
}

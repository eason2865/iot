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

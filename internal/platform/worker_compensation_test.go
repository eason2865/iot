package platform

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	dto "github.com/prometheus/client_model/go"

	"iot/internal/telemetry"
)

type recordingTelemetryMarker map[string]bool

func (m recordingTelemetryMarker) MarkTelemetryTDengineWrittenContext(_ context.Context, records ...telemetry.Record) error {
	for _, rec := range records {
		m[rec.MsgID] = true
	}
	return nil
}

func (m recordingTelemetryMarker) MarkTelemetryTDengineRejected(_ context.Context, rec telemetry.Record, reason string) (telemetry.SinkState, error) {
	m[rec.MsgID] = false
	return telemetry.SinkState{Rejection: reason}, nil
}

func TestCompensationSkipsPermanentFieldsButRetriesOutages(t *testing.T) {
	for _, outage := range []bool{false, true} {
		t.Run(fmt.Sprint("outage=", outage), func(t *testing.T) {
			var inserts []string
			var mu sync.Mutex
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				mu.Lock()
				inserts = append(inserts, string(body))
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				if outage {
					http.Error(w, "unavailable", http.StatusServiceUnavailable)
					return
				}
				fmt.Fprint(w, `{"code":0,"column_meta":[["affected_rows","INT",4]],"data":[[1]],"rows":1}`)
			}))
			defer server.Close()
			db, err := sql.Open("taosRestful", "root:password@http("+strings.TrimPrefix(server.URL, "http://")+")/")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			worker := &Worker{metrics: NewMetrics(), tdengine: &TDengineWriter{db: db, database: "test", table: "telemetry_v2"}}
			poison := telemetry.Record{TenantID: "t", DeviceID: "d", MsgID: strings.Repeat("x", 65), Type: "temp", Version: "v1", Ts: 1730000000000}
			good := poison
			good.MsgID = "healthy"
			marked := recordingTelemetryMarker{}
			advance := worker.compensateTelemetryRows(t.Context(), []telemetry.Record{poison, good}, marked)
			if advance == outage {
				t.Fatalf("advance=%v outage=%v", advance, outage)
			}
			if rejected, ok := marked[poison.MsgID]; !ok || rejected || marked[good.MsgID] == outage {
				t.Fatalf("incorrect completion markers: %v", marked)
			}
			expected := map[string]float64{"permanent_error": 1, "transient_error": 0, "ok": 1}
			if outage {
				expected["transient_error"], expected["ok"] = 1, 0
			}
			for result, want := range expected {
				var metric dto.Metric
				if err := worker.metrics.deviceWorkerTotal.WithLabelValues("telemetry_compensate", result).Write(&metric); err != nil {
					t.Fatal(err)
				}
				if got := metric.GetCounter().GetValue(); got != want {
					t.Fatalf("%s count=%v want=%v", result, got, want)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if len(inserts) != 1 || !strings.Contains(inserts[0], "healthy") {
				t.Fatalf("expected only healthy row sent to sink: %v", inserts)
			}
		})
	}
}

type timedOutMarker struct {
	recordingTelemetryMarker
	calls int
}

func (m *timedOutMarker) MarkTelemetryTDengineWrittenContext(ctx context.Context, records ...telemetry.Record) error {
	m.calls++
	if m.calls == 1 {
		return context.DeadlineExceeded
	}
	return m.recordingTelemetryMarker.MarkTelemetryTDengineWrittenContext(ctx, records...)
}

func TestReceiptTimeoutRetriesOnlyWhileWorkerIsRunning(t *testing.T) {
	rec := telemetry.Record{MsgID: "once"}
	for _, stopped := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		if stopped {
			cancel()
		}
		m := &timedOutMarker{recordingTelemetryMarker: recordingTelemetryMarker{}}
		err := confirmWrite(ctx, m, rec)
		cancel()
		if stopped && (m.calls != 1 || err == nil) || !stopped && (m.calls != 2 || err != nil || !m.recordingTelemetryMarker[rec.MsgID]) {
			t.Fatalf("stopped=%v calls=%d err=%v", stopped, m.calls, err)
		}
	}
}

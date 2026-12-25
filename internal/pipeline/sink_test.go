package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/instrument"
	"iot/internal/telemetry"
	"iot/internal/telemetry/tdengine"
)

func TestCompensationCancellationInterruptsTDengineRequest(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	insert := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(entered); <-release })
	defer unblock()
	sinkMetrics := instrument.NewMetrics()
	worker := &Worker{tdengine: mockWriter(t, insert, sinkMetrics)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	marked := recordingTelemetryMarker{}
	done := make(chan bool, 1)
	go func() {
		done <- worker.compensateTelemetryRows(ctx, []telemetry.Record{{TenantID: "t", DeviceID: "d", MsgID: "m", Type: "temp", Version: "v1", Ts: time.Now().UnixMilli()}}, marked)
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("TDengine request not reached")
	}
	cancel()
	select {
	case advance := <-done:
		if advance || len(marked) != 0 {
			t.Fatal("cancelled write was marked complete")
		}
	case <-time.After(300 * time.Millisecond):
		// Release the old implementation before DB.Close waits for its Exec.
		unblock()
		<-done
		t.Fatal("cancelled compensation is stuck in TDengine HTTP request")
	}
}

func TestPartialTDengineBatchLeavesReceiptsPending(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	var attempts atomic.Int32
	insert := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// The first response reports only one row, recovery writes both.
		fmt.Fprintf(w, `{"code":0,"column_meta":[["affected_rows","INT",4]],"data":[[%d]],"rows":1}`, attempts.Add(1))
	})
	sinkMetrics := instrument.NewMetrics()
	td := mockWriter(t, insert, sinkMetrics)
	worker := Worker{store: s, compensation: s, tdengine: td}
	var batch []kafka.Message
	for _, id := range []string{"a", "b"} {
		rec, err := s.RecordTelemetryContext(ctx, contracts.Envelope{TenantID: "t", DeviceID: "d", MsgID: id, Type: "temp", Version: "v1", Ts: time.Now().UnixMilli(), Payload: []byte("{}")})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		batch = append(batch, kafka.Message{Value: raw})
	}
	reader := new(commitCount)
	worker.telemetryReader = reader
	if err := worker.handleTelemetry(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 1 || reader.n != 2 || !strings.Contains(scrapeMetrics(t, sinkMetrics), `iot_tdengine_write_total{result="error"} 1`+"\n") {
		t.Fatal("a partial write should defer the durable batch without row retries")
	}
	rows, _, err := s.ClaimUnwrittenTelemetry(ctx, 0, 0, nil, 16)
	if err != nil || len(rows) != 2 {
		t.Fatalf("pending=%d err=%v", len(rows), err)
	}
	result := worker.compensateBatch(ctx, rows, s)
	if result != (compensationResult{written: 2}) || attempts.Load() != 2 {
		t.Fatalf("recovery=%+v attempts=%d", result, attempts.Load())
	}
	pending, err := s.ReadPendingTelemetry(ctx, rows)
	if err != nil || len(pending) != 0 {
		t.Fatalf("still pending=%d err=%v", len(pending), err)
	}

}

// Emulate schema inspection before handing actual INSERTs to the fault fixture.
func mockWriter(t *testing.T, inserts http.Handler, meter *instrument.Metrics) *tdengine.Writer {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch q := string(data); {
		case strings.HasPrefix(q, "CREATE "):
			fmt.Fprint(w, `{"code":0,"column_meta":[["affected_rows","INT",4]],"data":[[0]],"rows":1}`)
		case strings.HasPrefix(q, "SELECT "):
			fmt.Fprint(w, `{"code":0,"column_meta":[["precision","VARCHAR",8]],"data":[["ms"]],"rows":1}`)
		case strings.HasPrefix(q, "DESCRIBE "):
			fmt.Fprint(w, `{"code":0,"column_meta":[["field","VARCHAR",64],["type","VARCHAR",16],["length","INT",4],["note","VARCHAR",32],["encode","VARCHAR",16],["compress","VARCHAR",16],["level","VARCHAR",16]],"data":[["msg_id","VARCHAR",64,"COMPOSITE KEY",null,null,null]],"rows":1}`)
		default:
			r.Body = io.NopCloser(bytes.NewReader(data))
			inserts.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(server.Close)
	writer, err := tdengine.New(tdengine.Config{DSN: "root:password@http(" + strings.TrimPrefix(server.URL, "http://") + ")/", Database: "test"}, meter)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	return writer
}

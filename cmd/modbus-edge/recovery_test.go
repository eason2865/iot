package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"iot/internal/contracts"
	"iot/internal/edge"
)

// Only the last queued record has a platform receipt. A restart between
// windows must preserve progress even if all MQTT attempts failed.
func TestRecoverFullQueue(t *testing.T) {
	for _, tc := range []struct {
		name     string
		capacity int
		mqttDown bool
	}{
		{"single_with_mqtt_down", 1, true},
		{"across_restart_with_mqtt_down", contracts.MaxTelemetryReceiptBatch + 1, true},
		{"across_restart_with_puback", contracts.MaxTelemetryReceiptBatch + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capacity := tc.capacity
			savedID := fmt.Sprint(capacity)
			configureRecoveryFixture(t, capacity, func(id string) bool { return id == savedID })
			broker := &captureBroker{t: t, fail: tc.mqttDown}
			start := func() *collector {
				t.Helper()
				c, err := configure()
				if err != nil {
					t.Fatal(err)
				}
				c.mqtt = broker
				t.Cleanup(c.http.CloseIdleConnections)
				return c
			}
			c := start()
			defer func() { c.store.Close() }()
			fillRecoveryQueue(t, c.store, capacity)
			if capacity > contracts.MaxTelemetryReceiptBatch {
				if err := c.collect(t.Context()); !errors.Is(err, edge.ErrFull) {
					t.Fatalf("first unconfirmed window: %v", err)
				}
				if err := c.store.Close(); err != nil {
					t.Fatal(err)
				}
				c = start()
			}
			err := c.collect(t.Context())
			if err == nil || errors.Is(err, edge.ErrFull) {
				t.Fatalf("new sample should be queued awaiting its receipt: %v", err)
			}
			rows, _, err := c.store.RecoveryBatches(capacity, 0)
			if err != nil || len(rows) != capacity {
				t.Fatalf("queued %d: %v", len(rows), err)
			}
			ids := map[string]bool{}
			for _, s := range rows {
				ids[s.Envelope.MsgID] = true
			}
			for i := 1; i < capacity; i++ {
				if !ids[fmt.Sprint(i)] {
					t.Fatalf("discarded unconfirmed sample %d", i)
				}
			}
			if ids[savedID] {
				t.Fatal("receipt did not free a slot")
			}
			liveCount := 0
			for _, sent := range broker.messages {
				if !sent.Backfill && ids[sent.MsgID] {
					liveCount++
				}
				if sent.MsgID == savedID {
					t.Fatal("republished an already confirmed sample")
				}
			}
			if liveCount != 1 {
				t.Fatalf("retained live publishes: %d", liveCount)
			}
		})
	}
}

// Interrupt each drain at the same publish budget, including after reopening the queue.
func TestInterruptedReplayResumesAtUnattemptedSample(t *testing.T) {
	const capacity = 127
	var stored atomic.Bool
	configureRecoveryFixture(t, capacity, func(id string) bool { return id == "127" && stored.Load() })
	open := func() *collector {
		t.Helper()
		c, err := configure()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.http.CloseIdleConnections)
		return c
	}
	c := open()
	defer func() { c.store.Close() }()
	fillRecoveryQueue(t, c.store, capacity)
	run := func() ([]contracts.Envelope, error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		b := &captureBroker{t: t}
		b.onPublish = func(e contracts.Envelope) {
			if e.MsgID == "127" {
				stored.Store(true)
			}
			if len(b.messages) == 103 {
				cancel()
			}
		}
		c.mqtt = b
		err := c.collect(ctx)
		return b.messages, err
	}
	first, err := run()
	if !errors.Is(err, edge.ErrFull) || len(first) == 0 || stored.Load() {
		t.Fatalf("first drain: attempts=%d err=%v", len(first), err)
	}
	if err := c.store.Close(); err != nil {
		t.Fatal(err)
	}
	c = open()
	second, err := run()
	if errors.Is(err, edge.ErrFull) || len(second) == 0 || !stored.Load() {
		t.Fatalf("resumed drain did not reach healthy tail: attempts=%d err=%v", len(second), err)
	}
	last, _ := strconv.Atoi(first[len(first)-1].MsgID)
	if second[0].MsgID != strconv.Itoa(last+1) {
		t.Fatalf("resumed at %s after %d", second[0].MsgID, last)
	}
	rows, _, err := c.store.RecoveryBatches(capacity, 0)
	if err != nil || len(rows) != capacity {
		t.Fatalf("remaining rows=%d err=%v", len(rows), err)
	}
	for i := 0; i < capacity-1; i++ {
		if rows[i].Envelope.MsgID != strconv.Itoa(i+1) {
			t.Fatalf("lost pending record %d", i+1)
		}
	}
	live := second[len(second)-1]
	if live.Backfill || live.MsgID != rows[capacity-1].Envelope.MsgID {
		t.Fatal("new field reading was not retained")
	}
	t.Logf("round 1 ended at %d; resumed at %s, received 127, retained 126 pending IDs and the new reading", last, second[0].MsgID)
}

const recoveryProfile = `{"productId":"energy-storage","protocol":"modbus-tcp","unitId":17,"registers":[{"metric":"soc","address":0,"table":"input","encoding":"uint16","scale":0.1}]}`

func configureRecoveryFixture(t *testing.T, capacity int, hasReceipt func(string) bool) {
	t.Helper()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/access") {
			io.WriteString(w, recoveryProfile)
			return
		}
		var query, found receiptIDs
		if err := json.NewDecoder(r.Body).Decode(&query); err != nil {
			t.Error(err)
			return
		}
		for _, id := range query.MessageIDs {
			if hasReceipt(id) {
				found.MessageIDs = append(found.MessageIDs, id)
			}
		}
		json.NewEncoder(w).Encode(found)
	}))
	t.Cleanup(api.Close)
	setupFieldDevice(t, api.URL)
	t.Setenv("EDGE_QUEUE_LIMIT", strconv.Itoa(capacity))
}

func fillRecoveryQueue(t *testing.T, store *edge.Store, capacity int) {
	t.Helper()
	for i := 1; i <= capacity; i++ {
		_, err := store.Enqueue(contracts.Envelope{MsgID: fmt.Sprint(i), Ts: 1700000000000, TenantID: "station", DeviceID: "bms", ProductID: "energy-storage", Type: "telemetry", Version: "v1", Payload: json.RawMessage(`{"soc":50}`)})
		if err != nil {
			t.Fatal(err)
		}
	}
}

type delayedGateway struct {
	receipts int
}

func (g *delayedGateway) RoundTrip(req *http.Request) (*http.Response, error) {
	// A 4.9s Core response and 200ms of network latency.
	select {
	case <-req.Context().Done():
		return nil, req.Context().Err()
	case <-time.After(5100 * time.Millisecond):
	}
	w := httptest.NewRecorder()
	if req.Method == http.MethodGet {
		io.WriteString(w, recoveryProfile)
	} else {
		defer req.Body.Close()
		g.receipts++
		switch g.receipts {
		case 1, 2: // Backlog precheck and first confirmation.
			io.WriteString(w, `{"messageIds":[]}`)
		case 3:
			_, _ = io.Copy(w, req.Body)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}
	return w.Result(), nil
}

func TestSlowGatewayReceipts(t *testing.T) {
	setupFieldDevice(t, "https://api.example.test")
	c, err := configure()
	if err != nil {
		t.Fatal(err)
	}
	defer c.store.Close()
	fillRecoveryQueue(t, c.store, 1)
	c.http.Transport = &delayedGateway{}
	c.mqtt = &captureBroker{t: t}
	synctest.Test(t, func(t *testing.T) {
		if err := c.collect(t.Context()); err != nil {
			t.Fatal(err)
		}
		if rows, _, err := c.store.RecoveryBatches(2, 0); err != nil || len(rows) != 0 {
			t.Fatalf("pending after slow confirmations: %v err=%v", rows, err)
		}
		if err := c.collect(t.Context()); err == nil || !strings.Contains(err.Error(), "telemetry receipts HTTP 503") {
			t.Fatalf("lost gateway status: %v", err)
		}
		if rows, _, err := c.store.RecoveryBatches(2, 0); err != nil || len(rows) != 1 {
			t.Fatalf("pending after 503: %v err=%v", rows, err)
		}
	})
}

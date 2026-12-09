package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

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
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/access") {
					io.WriteString(w, `{"productId":"energy-storage","protocol":"modbus-tcp","unitId":17,"registers":[{"metric":"soc","address":0,"table":"input","encoding":"uint16","scale":0.1}]}`)
					return
				}
				var query, found receiptIDs
				if err := json.NewDecoder(r.Body).Decode(&query); err != nil {
					t.Error(err)
					return
				}
				for _, id := range query.MessageIDs {
					if id == savedID {
						found.MessageIDs = append(found.MessageIDs, id)
					}
				}
				json.NewEncoder(w).Encode(found)
			}))
			defer api.Close()
			setupFieldDevice(t, api.URL)
			t.Setenv("EDGE_QUEUE_LIMIT", strconv.Itoa(capacity))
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
			for i := 1; i <= capacity; i++ {
				_, err := c.store.Enqueue(contracts.Envelope{MsgID: fmt.Sprint(i), Ts: 1700000000000, TenantID: "station", DeviceID: "bms", ProductID: "energy-storage", Type: "telemetry", Version: "v1", Payload: json.RawMessage(`{"soc":50}`)})
				if err != nil {
					t.Fatal(err)
				}
			}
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
			rows, err := c.store.NextBatch(capacity, 0)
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

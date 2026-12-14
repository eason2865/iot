package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"iot/internal/contracts"
	"iot/internal/edge"
)

type captureBroker struct {
	mqtt.Client
	messages  []contracts.Envelope
	fail      bool
	onPublish func(contracts.Envelope)
	t         *testing.T
}

func (*captureBroker) IsConnected() bool { return true }
func (b *captureBroker) Publish(topic string, qos byte, retained bool, data any) mqtt.Token {
	b.t.Helper()
	if topic != "tenant/station/device/bms/telemetry" || qos != 1 || retained {
		b.t.Fatalf("unexpected delivery %s %d %v", topic, qos, retained)
	}
	env, err := contracts.DecodeEnvelope(data.([]byte))
	if err != nil {
		b.t.Fatal(err)
	}
	b.messages = append(b.messages, env)
	if b.onPublish != nil {
		b.onPublish(env)
	}
	done := make(chan struct{})
	close(done)
	if b.fail {
		err = errors.New("PUBACK lost")
	}
	return immediateAck{done: done, err: err}
}

func (*captureBroker) Disconnect(uint) {}

type immediateAck struct {
	err error
	mqtt.Token
	done chan struct{}
}

func (ack immediateAck) Done() <-chan struct{} { return ack.done }
func (ack immediateAck) Error() error          { return ack.err }

func TestRevokedProfileStopsFieldReadsAndTelemetry(t *testing.T) {
	var requests atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/device-api/v1/tenants/station/devices/bms/telemetry/receipts" {
			io.Copy(w, r.Body)
			return
		}
		tenant, secret, ok := r.BasicAuth()
		if r.URL.Path != "/device-api/v1/tenants/station/devices/bms/access" || !ok || tenant != "station" || secret != "device-only" {
			http.Error(w, "wrong identity", 400)
			return
		}
		if requests.Add(1) > 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(w, `{"productId":"energy-storage","protocol":"modbus-tcp","unitId":17,"registers":[{"metric":"soc","address":0,"table":"input","encoding":"uint16","scale":0.1}]}`)
	}))
	defer api.Close()
	reads := setupFieldDevice(t, api.URL)
	c, err := configure()
	if err != nil {
		t.Fatal(err)
	}
	defer c.store.Close()
	defer c.http.CloseIdleConnections()
	broker := &captureBroker{t: t}
	c.mqtt = broker
	if err := c.collect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.collect(context.Background()); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("revoked profile: %v", err)
	}
	if requests.Load() != 2 || reads.Load() != 1 || len(broker.messages) != 1 {
		t.Fatalf("profile reads=%d field reads=%d messages=%d", requests.Load(), reads.Load(), len(broker.messages))
	}
	env := broker.messages[0]
	var fields map[string]float64
	if err := json.Unmarshal(env.Payload, &fields); err != nil || fields["soc"] != 82.5 || env.ProductID != "energy-storage" || env.TenantID != "station" || env.DeviceID != "bms" {
		t.Fatalf("invalid sample %+v", env)
	}
}

func setupFieldDevice(t *testing.T, origin string) *atomic.Int32 {
	t.Helper()
	field, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var reads atomic.Int32
	done := make(chan struct{})
	t.Cleanup(func() { field.Close(); <-done })
	go func() {
		defer close(done)
		for {
			conn, err := field.Accept()
			if err != nil {
				return
			}
			reads.Add(1)
			var req [12]byte
			if _, err := io.ReadFull(conn, req[:]); err == nil {
				_, _ = conn.Write([]byte{0, 1, 0, 0, 0, 5, 17, 4, 2, 3, 57})
			}
			conn.Close()
		}
	}()
	t.Setenv("EDGE_STATE_DIR", t.TempDir())
	t.Setenv("EDGE_API_URL", origin)
	t.Setenv("EDGE_MQTT_URL", "tcp://127.0.0.1:1883")
	t.Setenv("EDGE_TENANT_ID", "station")
	t.Setenv("EDGE_DEVICE_ID", "bms")
	t.Setenv("EDGE_DEVICE_SECRET", "device-only")
	t.Setenv("EDGE_POLL_INTERVAL", "1s")
	t.Setenv("MODBUS_ENDPOINT", field.Addr().String())
	return &reads
}

// Drive the normal sampling cycle with a real TCP instrument and HTTP endpoint.
// Restart after either an ambiguous publish or a PUBACK without an inbox receipt.
func TestGenericMeterOfflineRestartAndReplay(t *testing.T) {
	t.Run("lost PUBACK", func(t *testing.T) { testOfflineReplay(t, true) })
	t.Run("PUBACK without platform receipt", func(t *testing.T) { testOfflineReplay(t, false) })
}

func testOfflineReplay(t *testing.T, losePublishAck bool) {
	t.Helper()
	var admit atomic.Bool
	var admitted sync.Map
	ctx := t.Context()
	var status atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if code := status.Load(); code != 0 {
			w.WriteHeader(int(code))
			return
		}
		if r.URL.Path == "/device-api/v1/tenants/station/devices/bms/telemetry/receipts" {
			var query, found receiptIDs
			if err := json.NewDecoder(r.Body).Decode(&query); err != nil {
				t.Error(err)
				return
			}
			for _, id := range query.MessageIDs {
				if _, ok := admitted.Load(id); ok {
					found.MessageIDs = append(found.MessageIDs, id)
				}
			}
			json.NewEncoder(w).Encode(found)
			return
		}
		io.WriteString(w, `{"productId":"fleet-terminal","protocol":"modbus-tcp","unitId":17,"registers":[{"metric":"speedKmh","address":0,"table":"input","encoding":"uint16","scale":0.1}]}`)
	}))
	defer api.Close()
	reads := setupFieldDevice(t, api.URL)
	t.Setenv("EDGE_QUEUE_LIMIT", "2")
	broker := &captureBroker{t: t, fail: losePublishAck, onPublish: func(env contracts.Envelope) {
		if admit.Load() {
			admitted.Store(env.MsgID, true)
		}
	}}
	start := func() *collector {
		c, err := configure()
		if err != nil {
			t.Fatal(err)
		}
		c.mqtt = broker
		return c
	}
	c := start()
	status.Store(503)
	if c.collect(ctx) == nil || reads.Load() != 0 {
		t.Fatal("cold start sampled without a profile")
	}
	status.Store(0)
	if c.collect(ctx) == nil || len(broker.messages) != 1 {
		t.Fatal("expected ambiguous publish")
	}
	original := broker.messages[0]
	if original.Backfill || !strings.Contains(string(original.Payload), "speedKmh") {
		t.Fatal(original)
	}
	if err := c.store.Close(); err != nil {
		t.Fatal(err)
	}
	c.http.CloseIdleConnections()
	c = start()
	defer c.store.Close()
	defer c.http.CloseIdleConnections()
	status.Store(503)
	if c.collect(ctx) == nil || reads.Load() != 2 {
		t.Fatal("offline restart did not sample")
	}
	if !errors.Is(c.collect(ctx), edge.ErrFull) {
		t.Fatal("full queue must report data loss explicitly")
	}
	broker.fail = false
	admit.Store(true)
	status.Store(0)
	if err := c.collect(ctx); err != nil {
		t.Fatal(err)
	}
	if len(broker.messages) != 4 {
		t.Fatal(broker.messages)
	}
	replay, offline, live := broker.messages[1], broker.messages[2], broker.messages[3]
	if !replay.Backfill || replay.MsgID != original.MsgID || replay.Ts != original.Ts || string(replay.Payload) != string(original.Payload) || live.Backfill || !offline.Backfill || offline.MsgID == original.MsgID {
		t.Fatalf("incorrect replay: %+v", broker.messages)
	}
	if batch, _, err := c.store.RecoveryBatches(1, 0); len(batch) != 0 || err != nil {
		t.Fatalf("queue after receipt: %v %v", batch, err)
	}
	status.Store(403)
	if c.collect(ctx) == nil {
		t.Fatal("accepted denied profile")
	}
	status.Store(503)
	before := reads.Load()
	if c.collect(ctx) == nil || reads.Load() != before {
		t.Fatal("used revoked profile during outage")
	}
}

func TestPartialPlatformReceiptKeepsUnconfirmedSamples(t *testing.T) {
	const confirmed = "second"
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var query receiptIDs
		if err := json.NewDecoder(r.Body).Decode(&query); err != nil || len(query.MessageIDs) == 0 {
			http.Error(w, "missing receipt query", 400)
			return
		}
		_ = json.NewEncoder(w).Encode(receiptIDs{MessageIDs: []string{confirmed, "unrequested"}})
	}))
	defer api.Close()
	setupFieldDevice(t, api.URL)
	c, err := configure()
	if err != nil {
		t.Fatal(err)
	}
	defer c.store.Close()
	defer c.http.CloseIdleConnections()
	for _, id := range []string{"first", confirmed} {
		if _, err := c.store.Enqueue(contracts.Envelope{MsgID: id}); err != nil {
			t.Fatal(err)
		}
	}
	sends := 0
	err = c.store.Sync(t.Context(), contracts.Envelope{}, func(_ context.Context, s edge.Sample, backfill bool) error {
		sends++
		if s.Envelope.MsgID != "first" || !backfill {
			t.Fatalf("unexpected replay: %+v", s)
		}
		return nil
	}, c.lookupReceipts)
	if err == nil || sends != 1 {
		t.Fatalf("sends=%d err=%v", sends, err)
	}
	batch, _, err := c.store.RecoveryBatches(2, 0)
	if err != nil || len(batch) != 1 || batch[0].Envelope.MsgID != "first" {
		t.Fatalf("remaining=%v err=%v", batch, err)
	}
}

func TestEdgeURLsEscapeEachIdentifierOnce(t *testing.T) {
	const origin = "https://api.example.test"
	setupFieldDevice(t, origin)
	t.Setenv("EDGE_TENANT_ID", "area%20")
	for id, encoded := range map[string]string{"meter-50%": "meter-50%25", "meter%20A": "meter%2520A", "meter A": "meter%20A"} {
		t.Setenv("EDGE_DEVICE_ID", id)
		c, err := configure()
		if err != nil {
			t.Fatal(err)
		}
		c.store.Close()
		base := origin + "/device-api/v1/tenants/area%2520/devices/" + encoded
		if c.profileURL != base+"/access" || c.receiptURL != base+"/telemetry/receipts" {
			t.Fatal(c.profileURL, c.receiptURL)
		}
	}
}

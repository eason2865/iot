package demo

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	bolt "go.etcd.io/bbolt"

	"iot/internal/contracts"
	"iot/internal/platform"
)

func TestServiceSeedsTopologyAndEmitsTraffic(t *testing.T) {
	ctx := context.Background()
	managementAPI := newRecordingManagementAPI()
	buses := newRecordingBusFactory()

	db, err := bolt.Open(filepath.Join(t.TempDir(), "acks.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	svc := newService(Config{
		TenantCount:      2,
		DevicesPerTenant: 2,
		TenantPrefix:     "demo",
		ProductID:        "product-demo",
	}, ackOutbox{db}, managementAPI, buses, rand.New(rand.NewSource(7)))

	if err := svc.EnsureTopology(ctx); err != nil {
		t.Fatalf("EnsureTopology() error = %v", err)
	}

	if got := len(managementAPI.tenants); got != 2 {
		t.Fatalf("tenant seed count = %d, want 2", got)
	}
	if got := len(managementAPI.devices); got != 4 {
		t.Fatalf("device seed count = %d, want 4", got)
	}

	if err := svc.EmitTelemetry(ctx); err != nil {
		t.Fatalf("EmitTelemetry() error = %v", err)
	}
	if err := svc.EmitCommand(ctx); err != nil {
		t.Fatalf("EmitCommand() error = %v", err)
	}

	if got := len(buses.publishCalls); got < 1 {
		t.Fatalf("publish calls = %d, want >= 1", got)
	}
	if got := len(managementAPI.commands); got != 1 {
		t.Fatalf("command create count = %d, want 1", got)
	}

	tenantID := managementAPI.tenants[0].id
	deviceID := managementAPI.devices[0].deviceID
	downlinkTopic, err := contracts.BuildCommandTopic(tenantID, deviceID)
	if err != nil {
		t.Fatalf("BuildCommandTopic() error = %v", err)
	}
	agent := buses.busForTenant(tenantID)
	if agent == nil {
		t.Fatal("tenant bus not created")
	}

	downlink := platform.CommandDownlink{
		ID:       "cmd-123",
		TenantID: tenantID,
		DeviceID: deviceID,
	}
	payload, err := json.Marshal(downlink)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	agent.dispatch(downlinkTopic, payload)

	ackTopic, err := contracts.BuildAckTopic(tenantID, deviceID)
	if err != nil {
		t.Fatalf("BuildAckTopic() error = %v", err)
	}
	if !buses.hasPublish(ackTopic) {
		t.Fatalf("expected ACK publish on %s", ackTopic)
	}
	if !strings.Contains(string(buses.lastPublishPayload(ackTopic)), `"commandId":"cmd-123"`) {
		t.Fatalf("ack payload = %s, want commandId", string(buses.lastPublishPayload(ackTopic)))
	}
}

type recordingManagementAPI struct {
	tenants   []struct{ id, name string }
	devices   []struct{ tenantID, deviceID, productID string }
	commands  []platform.Command
	onCommand func()
}

func newRecordingManagementAPI() *recordingManagementAPI { return &recordingManagementAPI{} }

func (r *recordingManagementAPI) CreateTenant(ctx context.Context, id, name string) error {
	r.tenants = append(r.tenants, struct{ id, name string }{id: id, name: name})
	return nil
}

func (r *recordingManagementAPI) CreateDevice(ctx context.Context, tenantID, deviceID, productID string) error {
	r.devices = append(r.devices, struct{ tenantID, deviceID, productID string }{tenantID: tenantID, deviceID: deviceID, productID: productID})
	return nil
}

func (r *recordingManagementAPI) CreateCommand(ctx context.Context, tenantID, deviceID string, payload json.RawMessage) (platform.Command, error) {
	cmd := platform.Command{ID: fmt.Sprintf("cmd-%d", len(r.commands)+1), TenantID: tenantID, DeviceID: deviceID, Payload: payload}
	r.commands = append(r.commands, cmd)
	if r.onCommand != nil {
		r.onCommand()
	}
	return cmd, nil
}

type recordingBusFactory struct {
	publishMu    sync.Mutex
	buses        map[string]*recordingBus
	publishCalls []struct {
		topic   string
		payload []byte
	}
}

func newRecordingBusFactory() *recordingBusFactory {
	return &recordingBusFactory{buses: map[string]*recordingBus{}}
}

func (f *recordingBusFactory) NewClient(ctx context.Context, tenantID string) (Bus, error) {
	bus := &recordingBus{subscriptions: map[string]func(string, []byte){}}
	bus.onPublish = func(topic string, payload []byte) {
		f.publishMu.Lock()
		defer f.publishMu.Unlock()
		f.publishCalls = append(f.publishCalls, struct {
			topic   string
			payload []byte
		}{topic: topic, payload: append([]byte(nil), payload...)})
	}
	f.buses[tenantID] = bus
	return bus, nil
}

func (f *recordingBusFactory) busForTenant(tenantID string) *recordingBus {
	return f.buses[tenantID]
}

func (f *recordingBusFactory) hasPublish(topic string) bool {
	for _, call := range f.publishCalls {
		if call.topic == topic {
			return true
		}
	}
	return false
}

func (f *recordingBusFactory) lastPublishPayload(topic string) []byte {
	for i := len(f.publishCalls) - 1; i >= 0; i-- {
		if f.publishCalls[i].topic == topic {
			return f.publishCalls[i].payload
		}
	}
	return nil
}

type recordingBus struct {
	subscriptions map[string]func(string, []byte)
	onPublish     func(topic string, payload []byte)
}

func (r *recordingBus) Publish(topic string, payload []byte) error {
	if r.onPublish != nil {
		r.onPublish(topic, payload)
	}
	return nil
}

func (r *recordingBus) Subscribe(topic string, handler func(string, []byte)) error {
	r.subscriptions[topic] = handler
	return nil
}

func (r *recordingBus) Close() error { return nil }

func (r *recordingBus) dispatch(topic string, payload []byte) {
	for pattern, handler := range r.subscriptions {
		if topicMatches(pattern, topic) {
			handler(topic, payload)
		}
	}
}

func TestAckOutboxSurvivesRestartAndChecksDevice(t *testing.T) {
	path := filepath.Join(t.TempDir(), "acks.db")
	open := func() *bolt.DB {
		db, err := bolt.Open(path, 0600, nil)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	box := ackOutbox{db}
	ack := platform.CommandAckMessage{TenantID: "t", DeviceID: "d", CommandID: "c", Status: "acked"}
	if _, err := box.save(ack); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	defer db.Close()
	box = ackOutbox{db}
	if err := box.confirm("t", "other", "c"); err != nil {
		t.Fatal(err)
	}
	page, err := box.page("t", "")
	if err != nil || len(page) != 1 || page[0].CommandID != "c" {
		t.Fatalf("pending=%v %v", page, err)
	}
	if err := box.confirm("t", "d", "c"); err != nil {
		t.Fatal(err)
	}
	page, err = box.page("t", "")
	if err != nil || len(page) != 0 {
		t.Fatalf("pending after receipt=%v %v", page, err)
	}
}

func TestAckRetryDoesNotGenerateBusinessTraffic(t *testing.T) {
	db, err := bolt.Open(filepath.Join(t.TempDir(), "acks.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	synctest.Test(t, func(t *testing.T) {
		api, buses := newRecordingManagementAPI(), newRecordingBusFactory()
		box := ackOutbox{db}
		svc := newService(Config{TenantCount: 1, DevicesPerTenant: 1, TickInterval: time.Minute}, box, api, buses, rand.New(rand.NewSource(7)))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- svc.Run(ctx) }()
		synctest.Wait()
		time.Sleep(6 * time.Second) // The first ACK retry has an empty outbox.
		if _, err := box.save(platform.CommandAckMessage{TenantID: "demo-tenant-0", DeviceID: "d", CommandID: "c", Status: "acked"}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(55 * time.Second)
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		var telemetry, acks int
		for _, call := range buses.publishCalls {
			switch {
			case strings.HasSuffix(call.topic, "/telemetry"):
				telemetry++
			case strings.HasSuffix(call.topic, "/ack"):
				acks++
			}
		}
		if telemetry != 2 || len(api.commands) != 2 || acks != 11 {
			t.Fatalf("after 61s: telemetry=%d commands=%d ACK retries=%d, want 2, 2, 11", telemetry, len(api.commands), acks)
		}
	})
}

func TestSlowAckRetriesDoNotStallBusinessTraffic(t *testing.T) {
	db, err := bolt.Open(filepath.Join(t.TempDir(), "acks.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	box := ackOutbox{db}
	const tenant = "demo-tenant-0"
	for i := range 8 {
		if _, err := box.save(platform.CommandAckMessage{TenantID: tenant, DeviceID: "d", CommandID: fmt.Sprint(i), Status: "acked"}); err != nil {
			t.Fatal(err)
		}
	}
	synctest.Test(t, func(t *testing.T) {
		api, buses := newRecordingManagementAPI(), newRecordingBusFactory()
		svc := newService(Config{TenantCount: 1, DevicesPerTenant: 1, TickInterval: time.Second}, box, api, buses, nil)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		if err := svc.EnsureTopology(ctx); err != nil {
			t.Fatal(err)
		}

		var activeRetries, completedRetries atomic.Int32
		var telemetry int
		buses.busForTenant(tenant).onPublish = func(topic string, _ []byte) {
			if strings.HasSuffix(topic, "/telemetry") {
				telemetry++
				return
			}
			if activeRetries.Add(1) != 1 {
				t.Error("ACK retries overlap")
			}
			time.Sleep(2 * time.Second)
			completedRetries.Add(1)
			activeRetries.Add(-1)
		}

		done := make(chan error, 1)
		go func() { done <- svc.Run(ctx) }()
		synctest.Wait()
		time.Sleep(18500 * time.Millisecond) // Between business ticks, during the seventh ACK.
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got := len(api.commands); got != 19 || telemetry != 19 {
			t.Errorf("after 18.5s: commands=%d telemetry=%d, want 19 each", got, telemetry)
		}
		if activeRetries.Load() != 0 || completedRetries.Load() != 7 {
			t.Errorf("at shutdown: active retries=%d completed=%d, want 0 and 7", activeRetries.Load(), completedRetries.Load())
		}
	})
}

func TestCancelDuringBurstStopsRemainingSends(t *testing.T) {
	for _, phase := range []string{"telemetry", "command"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			api, buses := newRecordingManagementAPI(), newRecordingBusFactory()
			svc := newService(Config{
				TenantCount: 1, DevicesPerTenant: 1,
				TelemetryBurstMin: 5, CommandBurstMin: 5,
			}, ackOutbox{}, api, buses, nil)
			if err := svc.EnsureTopology(ctx); err != nil {
				t.Fatal(err)
			}
			var telemetry int
			buses.busForTenant("demo-tenant-0").onPublish = func(topic string, _ []byte) {
				if strings.HasSuffix(topic, "/telemetry") {
					telemetry++
					if phase == "telemetry" && telemetry == 1 {
						cancel() // Shutdown while the first publish is still in flight.
					}
				}
			}
			if phase == "command" {
				api.onCommand = cancel
			}
			svc.runBurst(ctx)
			wantTelemetry, wantCommands := 1, 0
			if phase == "command" {
				wantTelemetry, wantCommands = 5, 1
			}
			if telemetry != wantTelemetry || len(api.commands) != wantCommands {
				t.Fatalf("telemetry=%d commands=%d, want %d and %d", telemetry, len(api.commands), wantTelemetry, wantCommands)
			}
		})
	}
}

func TestConfirmedCommandRedeliveryReusesExecutionAfterExpiry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "acks.db")
	synctest.Test(t, func(t *testing.T) {
		topic, _ := contracts.BuildCommandTopic("t", "d")
		downlink := platform.CommandDownlink{ID: "cmd", TenantID: "t", DeviceID: "d", ExpiresAt: time.Now().Add(time.Minute)}
		raw, _ := json.Marshal(downlink)
		for range 2 {
			db, err := bolt.Open(path, 0600, nil)
			if err != nil {
				t.Fatal(err)
			}
			f := newRecordingBusFactory()
			b, err := f.NewClient(t.Context(), "t")
			if err != nil {
				t.Fatal(err)
			}
			a := tenantAgent{tenantID: "t", bus: b, outbox: ackOutbox{db}}
			if err := a.subscribe(); err != nil {
				t.Fatal(err)
			}
			bus := f.busForTenant("t")
			bus.dispatch(topic, raw)
			if len(f.publishCalls) != 1 || !strings.Contains(string(f.publishCalls[0].payload), `"status":"acked"`) {
				t.Fatalf("result after delivery: %+v", f.publishCalls)
			}
			bus.dispatch("tenant/t/device/d/ack-receipt", []byte(`{"commandId":"cmd"}`))
			if page, err := a.outbox.page("t", ""); err != nil || len(page) != 0 {
				t.Fatalf("pending=%v err=%v", page, err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			time.Sleep(2 * time.Minute)
		}
	})
}

func TestResultRetentionNeverRemovesPendingAcks(t *testing.T) {
	db, err := bolt.Open(filepath.Join(t.TempDir(), "acks.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	synctest.Test(t, func(t *testing.T) {
		box := ackOutbox{db}
		save := func(id, device, status string) ([]byte, error) {
			return box.save(platform.CommandAckMessage{TenantID: "t", DeviceID: device, CommandID: id, Status: status})
		}
		confirm := func(id string) {
			if _, err := save(id, "d", "acked"); err != nil {
				t.Fatal(err)
			}
			if err := box.confirm("t", "d", id); err != nil {
				t.Fatal(err)
			}
		}
		confirm("first")
		if _, err := save("first", "other", "acked"); err == nil {
			t.Fatal("returned a different device's result")
		}
		if _, err := save("pending", "d", "acked"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(confirmedRetention + time.Second)
		confirm("second")
		page, err := box.page("t", "")
		if err != nil || len(page) != 1 || page[0].CommandID != "pending" {
			t.Fatalf("pending: %v %v", page, err)
		}
		raw, err := save("first", "d", "failed")
		if err != nil || !strings.Contains(string(raw), `"status":"failed"`) {
			t.Fatalf("expired result retained: %s %v", raw, err)
		}
	})
}

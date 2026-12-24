package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/runtimeconfig"
	"iot/internal/telemetry"
	"iot/internal/telemetry/tdengine"
)

func TestNormalizeAckTopicFiltersDefaultsToCanonicalFilter(t *testing.T) {
	got := normalizeAckTopicFilters(WorkerConfig{})
	want := []string{contracts.AckTopicFilter}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("normalizeAckTopicFilters() = %#v, want %#v", got, want)
	}
}

func TestNormalizeAckTopicFiltersKeepsSingleFilter(t *testing.T) {
	got := normalizeAckTopicFilters(WorkerConfig{
		AckTopicFilter: "tenant/t1/device/+/ack",
	})
	want := []string{"tenant/t1/device/+/ack"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("normalizeAckTopicFilters() = %#v, want %#v", got, want)
	}
}

func TestNormalizeAckTopicFiltersPrefersNonEmptyMultipleFilters(t *testing.T) {
	got := normalizeAckTopicFilters(WorkerConfig{
		AckTopicFilter:  "tenant/legacy/device/+/ack",
		AckTopicFilters: []string{"tenant/t1/device/+/ack", "", "tenant/t2/device/+/ack"},
	})
	want := []string{"tenant/t1/device/+/ack", "tenant/t2/device/+/ack"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("normalizeAckTopicFilters() = %#v, want %#v", got, want)
	}
}

func TestWorkerTenantAllowedDefaultsToAllTenants(t *testing.T) {
	worker := NewWorker(WorkerConfig{}, nil, nil, nil)
	if !worker.tenantAllowed("tenant-a") {
		t.Fatal("tenantAllowed() rejected tenant-a without an allowlist")
	}
}

func TestWorkerTenantAllowedRestrictsConfiguredTenants(t *testing.T) {
	worker := NewWorker(WorkerConfig{TenantIDs: []string{"tenant-a", "", "tenant-b"}}, nil, nil, nil)
	if !worker.tenantAllowed("tenant-a") {
		t.Fatal("tenantAllowed() rejected configured tenant-a")
	}
	if worker.tenantAllowed("tenant-c") {
		t.Fatal("tenantAllowed() accepted tenant-c outside the allowlist")
	}
}

// TestWorkerTenantAllowlistFromEnv pins the DEVICE_WORKER_TENANT_IDS wiring: an
// unset or blank value must not restrict anything, so deployments that predate
// the allowlist keep processing every tenant.
func TestWorkerTenantAllowlistFromEnv(t *testing.T) {
	for _, raw := range []string{"", " ", ",", " , "} {
		worker := NewWorker(WorkerConfig{TenantIDs: runtimeconfig.SplitCSV(raw)}, nil, nil, nil)
		if !worker.tenantAllowed("any-tenant") {
			t.Fatalf("SplitCSV(%q) restricted tenants; an empty allowlist must mean all tenants", raw)
		}
	}

	worker := NewWorker(WorkerConfig{TenantIDs: runtimeconfig.SplitCSV("tenant-a, tenant-b")}, nil, nil, nil)
	if !worker.tenantAllowed("tenant-b") {
		t.Fatal("tenantAllowed() rejected tenant-b from the parsed CSV allowlist")
	}
	if worker.tenantAllowed("tenant-c") {
		t.Fatal("tenantAllowed() accepted tenant-c outside the parsed CSV allowlist")
	}
}

func TestIsTelemetryDuplicate(t *testing.T) {
	if telemetry.IsDuplicate(nil) {
		t.Fatal("IsTelemetryDuplicate(nil) = true")
	}
	if telemetry.IsDuplicate(fmt.Errorf("other error")) {
		t.Fatal("IsTelemetryDuplicate() matched unrelated error")
	}
	wrapped := fmt.Errorf("record telemetry: %w", telemetry.ErrDuplicate)
	if !telemetry.IsDuplicate(wrapped) {
		t.Fatal("IsTelemetryDuplicate() missed wrapped ErrDuplicateTelemetry")
	}
}

func TestCommandDeliveryUsesStoredStatus(t *testing.T) {
	store := newMemoryStore()
	event := command.Record{ID: "c", TenantID: "t", DeviceID: "d", DispatchAttempts: 1}
	worker := &Worker{store: store}
	for _, tc := range []struct {
		status  contracts.CommandStatus
		deliver bool
	}{
		{contracts.CommandStatusCreated, true},
		{contracts.CommandStatusPublished, true},
		{contracts.CommandStatusSent, false},
		{contracts.CommandStatusAcked, false},
		{contracts.CommandStatusTimeout, false},
		{contracts.CommandStatusFailed, false},
		{"unknown", false},
	} {
		stored := event
		stored.Status = tc.status
		store.commands[event.ID] = stored
		_, deliver, err := worker.commandForDelivery(t.Context(), event)
		if err != nil || deliver != tc.deliver {
			t.Errorf("commandForDelivery for %q = (%v, %v), want (%v, nil)", tc.status, deliver, err, tc.deliver)
		}
	}
}

func TestTenantSetHashIsOrderIndependentAndStable(t *testing.T) {
	a := tenantSetHash([]string{"tenant-b", "tenant-a", "tenant-a", ""})
	b := tenantSetHash([]string{"tenant-a", "tenant-b"})
	if a != b {
		t.Fatalf("tenantSetHash differs for the same set: %q vs %q", a, b)
	}
	if tenantSetHash([]string{"tenant-a"}) == tenantSetHash([]string{"tenant-c"}) {
		t.Fatal("tenantSetHash collided for distinct sets")
	}
}

// flakyAckStore injects transient AckCommand failures to exercise the worker's
// retry-and-dead-letter path.
type flakyAckStore struct {
	*memoryStore
	failures int
	calls    int
}

type fakeMQTTMessage struct {
	topic   string
	payload []byte
}

func (m fakeMQTTMessage) Duplicate() bool   { return false }
func (m fakeMQTTMessage) Qos() byte         { return 1 }
func (m fakeMQTTMessage) Retained() bool    { return false }
func (m fakeMQTTMessage) Topic() string     { return m.topic }
func (m fakeMQTTMessage) MessageID() uint16 { return 0 }
func (m fakeMQTTMessage) Payload() []byte   { return m.payload }
func (m fakeMQTTMessage) Ack()              {}

func mustSeedCommand(t *testing.T, store *memoryStore, tenantID, deviceID string) command.Record {
	t.Helper()
	if _, err := store.CreateTenant(device.Tenant{ID: tenantID, Name: tenantID}); err != nil {
		t.Fatalf("CreateTenant() error = %v", err)
	}
	if _, err := store.CreateDevice(device.Device{TenantID: tenantID, DeviceID: deviceID, ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatalf("CreateDevice() error = %v", err)
	}
	cmd, err := store.CreateCommand(tenantID, deviceID, json.RawMessage(`{"switch":"on"}`))
	if err != nil {
		t.Fatalf("CreateCommand() error = %v", err)
	}
	return cmd
}

func TestHandleAckMessageRetriesTransientStoreError(t *testing.T) {
	base := newMemoryStore()
	cmd := mustSeedCommand(t, base, "tenant-a", "device-1")
	if _, err := base.AdmitCommandDelivery(t.Context(), cmd, command.DeliveryLease); err != nil {
		t.Fatal(err)
	}
	store := &flakyAckStore{memoryStore: base, failures: 1}
	worker := NewWorker(WorkerConfig{}, store, nil, nil)

	payload, _ := json.Marshal(command.AckMessage{Status: "acked", CommandID: cmd.ID, TenantID: "tenant-a", DeviceID: "device-1"})
	topic, err := contracts.BuildAckTopic("tenant-a", "device-1")
	if err != nil {
		t.Fatalf("BuildAckTopic() error = %v", err)
	}
	worker.handleAckMessage(nil, fakeMQTTMessage{topic: topic, payload: payload})

	if store.calls != 2 {
		t.Fatalf("AckCommand calls = %d, want 2 (one transient failure then success)", store.calls)
	}
	got, ok := base.GetCommand(cmd.ID)
	if !ok || got.Status != contracts.CommandStatusAcked {
		t.Fatalf("command status = %q, want acked", got.Status)
	}
}

func TestHandleAckMessageDoesNotRetryUnknownCommand(t *testing.T) {
	base := newMemoryStore()
	store := &flakyAckStore{memoryStore: base}
	worker := NewWorker(WorkerConfig{}, store, nil, nil)

	payload, _ := json.Marshal(command.AckMessage{Status: "acked", CommandID: "missing", TenantID: "tenant-a", DeviceID: "device-1"})
	topic, err := contracts.BuildAckTopic("tenant-a", "device-1")
	if err != nil {
		t.Fatalf("BuildAckTopic() error = %v", err)
	}
	worker.handleAckMessage(nil, fakeMQTTMessage{topic: topic, payload: payload})

	if store.calls != 1 {
		t.Fatalf("AckCommand calls = %d, want 1: a not-found command must not be retried", store.calls)
	}
}

func TestHandleAckMessageDeadLettersAfterRetriesExhausted(t *testing.T) {
	base := newMemoryStore()
	cmd := mustSeedCommand(t, base, "tenant-a", "device-1")
	store := &flakyAckStore{memoryStore: base, failures: ackStoreAttempts}
	// No DLQ writer configured: publishDeadLetter reports the misconfiguration,
	// and the handler must log it instead of panicking.
	worker := NewWorker(WorkerConfig{}, store, nil, nil)

	payload, _ := json.Marshal(command.AckMessage{Status: "acked", CommandID: cmd.ID, TenantID: "tenant-a", DeviceID: "device-1"})
	topic, err := contracts.BuildAckTopic("tenant-a", "device-1")
	if err != nil {
		t.Fatalf("BuildAckTopic() error = %v", err)
	}
	worker.handleAckMessage(nil, fakeMQTTMessage{topic: topic, payload: payload})

	if store.calls != ackStoreAttempts {
		t.Fatalf("AckCommand calls = %d, want %d", store.calls, ackStoreAttempts)
	}
	got, _ := base.GetCommand(cmd.ID)
	if got.Status == contracts.CommandStatusAcked {
		t.Fatal("command reached acked despite persistent store failures")
	}
}

type unavailableDeliveryStore struct{ *memoryStore }

func (s unavailableDeliveryStore) AdmitCommandDelivery(context.Context, command.Record, time.Duration) (command.Record, error) {
	return command.Record{}, errors.New("database unavailable")
}

func TestCommandDeliveryFailsClosed(t *testing.T) {
	base := newMemoryStore()
	cmd := mustSeedCommand(t, base, "tenant-a", "device-1")
	worker := NewWorker(WorkerConfig{}, unavailableDeliveryStore{base}, nil, nil)
	if _, deliver, err := worker.commandForDelivery(context.Background(), cmd); deliver || err == nil {
		t.Fatalf("unavailable database allowed publish: %t %v", deliver, err)
	}
	worker = NewWorker(WorkerConfig{}, base, nil, nil)
	foreign := cmd
	foreign.TenantID = "tenant-b"
	if _, deliver, err := worker.commandForDelivery(context.Background(), foreign); deliver || err != nil {
		t.Fatalf("foreign identity: %t %v", deliver, err)
	}
	if _, deliver, err := worker.commandForDelivery(context.Background(), command.Record{ID: "missing"}); deliver || err != nil {
		t.Fatalf("missing command: %t %v", deliver, err)
	}
	if _, deliver, err := worker.commandForDelivery(context.Background(), cmd); !deliver || err != nil {
		t.Fatalf("created command: %t %v", deliver, err)
	}
	if _, err := base.AckCommandResultContext(t.Context(), cmd.ID, cmd.TenantID, cmd.DeviceID, contracts.CommandResult{Status: contracts.CommandStatusAcked}); err != nil {
		t.Fatal(err)
	}
	if _, deliver, err := worker.commandForDelivery(context.Background(), cmd); deliver || err != nil {
		t.Fatalf("acked replay: %t %v", deliver, err)
	}
}

func (s *flakyAckStore) AckCommandResultContext(ctx context.Context, id, tenant, device string, result contracts.CommandResult) (command.Record, error) {
	s.calls++
	if s.calls <= s.failures {
		return command.Record{}, fmt.Errorf("transient store error")
	}
	return s.memoryStore.AckCommandResultContext(ctx, id, tenant, device, result)
}

func TestScopedWorkerAckSubscriptionsAndAdmission(t *testing.T) {
	w := NewWorker(WorkerConfig{TenantIDs: []string{"a", "b"}}, nil, nil, nil)
	defer w.acks.cancel()
	got := scopedAckTopics([]string{contracts.SharedAckTopicFilter, "tenant/a/device/individual/ack", "tenant/other/device/+/ack"}, w.tenantAllowlist)
	want := []string{"$share/iot-device-worker/tenant/a/device/+/ack", "$share/iot-device-worker/tenant/b/device/+/ack", "tenant/a/device/individual/ack"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("subscriptions %v", got)
	}
	msg := validAckMessage() // tenant t is outside this worker's scope
	w.handleAckMessage(nil, msg)
	if msg.acks.Load() != 1 {
		t.Fatal("out-of-scope ACK entered persistence path")
	}
}

func TestWorkerRequiresCompensationStoreWithTDengine(t *testing.T) {
	w := NewWorker(WorkerConfig{}, &failingAckStore{}, &tdengine.Writer{}, nil)
	if err := w.Run(t.Context()); err == nil {
		t.Fatal("TDengine worker started without compensation support")
	}
}

func TestHandleAckMessageRejectsUnattemptedDeliveryOnce(t *testing.T) {
	base := newMemoryStore()
	cmd := mustSeedCommand(t, base, "t", "d")
	store := &flakyAckStore{memoryStore: base}
	worker := NewWorker(WorkerConfig{}, store, nil, nil)
	defer worker.acks.cancel()
	msg := validAckMessage()
	msg.payload, _ = json.Marshal(command.AckMessage{CommandID: cmd.ID, TenantID: "t", DeviceID: "d", Status: "acked"})
	worker.handleAckMessage(nil, msg)
	got, _ := base.GetCommand(cmd.ID)
	if store.calls != 1 || msg.acks.Load() != 1 || got.Result != nil || got.Status != cmd.Status {
		t.Fatalf("calls=%d PUBACKs=%d command=%+v", store.calls, msg.acks.Load(), got)
	}
}

func TestTelemetryBatchesDoNotDelayCommands(t *testing.T) {
	p, err := NewPendingKafkaPublisher(KafkaPublisherConfig{Brokers: []string{"localhost:9092"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if p.telemetryWriter.BatchSize != 32 || p.telemetryWriter.BatchTimeout != 2*time.Millisecond || p.commandWriter.BatchSize != 1 ||
		p.commandWriter.RequiredAcks != kafka.RequireAll || p.telemetryWriter.RequiredAcks != kafka.RequireAll {
		t.Fatal("unexpected batching or Kafka durability settings")
	}
}

func TestPartitionConsumptionPreservesOrderWithoutBlockingOtherPartitions(t *testing.T) {
	started := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	unblock := make(chan struct{})
	msgs := []kafka.Message{{Partition: 0, Offset: 1}, {Partition: 0, Offset: 2}, {Partition: 0, Offset: 3}, {Partition: 0, Offset: 4}, {Partition: 4, Offset: 1}}
	var batches [][]int64
	err := consumePartitions(ctx, func(ctx context.Context) (kafka.Message, error) {
		if len(msgs) == 0 {
			<-ctx.Done()
			return kafka.Message{}, ctx.Err()
		}
		m := msgs[0]
		if m.Offset == 2 {
			select {
			case <-started:
			case <-ctx.Done():
				return kafka.Message{}, ctx.Err()
			}
		}
		msgs = msgs[1:]
		return m, nil
	}, 2, DefaultConsumerParallelism, func(ctx context.Context, batch []kafka.Message) error {
		m := batch[0]
		if m.Partition == 4 {
			close(unblock)
			return nil
		}
		if m.Offset == 1 {
			close(started)
			select {
			case <-unblock:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		var offsets []int64
		for _, message := range batch {
			offsets = append(offsets, message.Offset)
		}
		batches = append(batches, offsets)
		if batch[len(batch)-1].Offset == 4 {
			cancel()
		}
		return nil
	})
	if err != nil || !reflect.DeepEqual(batches, [][]int64{{1}, {2, 3}, {4}}) {
		t.Fatalf("batches=%v err=%v", batches, err)
	}
}

type admissionTimeoutStore struct {
	*memoryStore
	calls        int
	beforeReturn func()
	committed    bool
}

func (s *admissionTimeoutStore) AdmitCommandDelivery(ctx context.Context, event command.Record, lease time.Duration) (command.Record, error) {
	s.calls++
	if s.calls == 1 {
		if s.committed {
			if _, err := s.memoryStore.AdmitCommandDelivery(ctx, event, lease); err != nil {
				return command.Record{}, err
			}
		}
		s.beforeReturn()
		return command.Record{}, fmt.Errorf("lookup timeout: %w", context.DeadlineExceeded)
	}
	return s.memoryStore.AdmitCommandDelivery(ctx, event, lease)
}

func TestAdmissionTimeoutRechecksSubscriptionAndSequence(t *testing.T) {
	for _, committed := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			s := &admissionTimeoutStore{memoryStore: newMemoryStore(), committed: committed}
			cmd := mustSeedCommand(t, s.memoryStore, "tenant-a", "device-1")
			w := NewWorker(WorkerConfig{}, s, nil, nil)
			w.mqtt = commandTraceMQTT{}
			w.readiness.confirm(w.readiness.reset())
			s.beforeReturn = func() {
				g := w.readiness.reset()
				time.AfterFunc(time.Second, func() { w.readiness.confirm(g) })
			}
			start := time.Now()
			_, deliver, err := w.awaitAdmission(t.Context(), cmd)
			if err != nil || deliver == committed || s.calls != 2 || time.Since(start) < time.Second {
				t.Fatalf("committed=%t deliver=%t calls=%d err=%v elapsed=%v", committed, deliver, s.calls, err, time.Since(start))
			}
		})
	}
}

func TestHotPartitionCannotBlockReadyPartitions(t *testing.T) {
	// One neighbor originally had its own lane. The other shared lane 0.
	for _, tc := range []struct{ neighbor, burst, size int }{{1, 66, 1}, {6, 128, 16}} {
		t.Run(fmt.Sprintf("partition-%d", tc.neighbor), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			var offset int
			ready := make(chan struct{})
			err := consumePartitions(ctx, func(ctx context.Context) (kafka.Message, error) {
				offset++
				if offset <= tc.burst {
					return kafka.Message{Partition: 0, Offset: int64(offset)}, nil
				}
				if offset == tc.burst+1 {
					return kafka.Message{Partition: tc.neighbor}, nil
				}
				<-ctx.Done()
				return kafka.Message{}, ctx.Err()
			}, tc.size, DefaultConsumerParallelism, func(ctx context.Context, msgs []kafka.Message) error {
				if msgs[0].Partition == tc.neighbor {
					close(ready)
					return nil
				}
				select {
				case <-ready:
					cancel()
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			if err != nil || ctx.Err() != context.Canceled {
				t.Fatalf("other partition did not advance past burst: %v %v", err, ctx.Err())
			}
		})
	}
}

func TestTelemetryLanesFlushIndependently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		incoming := make(chan kafka.Message)
		jobs := make(chan []kafka.Message, 3)
		finished := make(chan int)
		go schedulePartitions(ctx, incoming, jobs, finished, 2)
		start := time.Now()
		incoming <- kafka.Message{Partition: 1}
		incoming <- kafka.Message{Partition: 2}
		incoming <- kafka.Message{Partition: 2, Offset: 1}
		full := <-jobs
		if len(full) != 2 || full[0].Partition != 2 || time.Since(start) != 0 {
			t.Fatalf("full lane waited %v, batch=%v", time.Since(start), full)
		}
		partial := <-jobs
		if len(partial) != 1 || partial[0].Partition != 1 || time.Since(start) != 20*time.Millisecond {
			t.Fatalf("sparse lane waited %v, batch=%v", time.Since(start), partial)
		}
		incoming <- kafka.Message{Partition: 1, Offset: 1}
		time.Sleep(40 * time.Millisecond)
		if len(jobs) != 0 {
			t.Fatal("second batch scheduled before previous batch finished")
		}
		finished <- 1
		if next := <-jobs; len(next) != 1 || next[0].Offset != 1 {
			t.Fatal(next)
		}
	})
}

func TestCoordinatorRecoveryDoesNotHideBusinessFailures(t *testing.T) {
	lost := fmt.Errorf("processing: %w", kafka.NotCoordinatorForGroup)
	if !rejoinConsumer(lost) || !rejoinConsumer(errors.Join(lost, kafka.IllegalGeneration)) {
		t.Fatal("coordinator failure did not trigger rejoin")
	}
	for _, err := range []error{kafka.GroupAuthorizationFailed, context.Canceled, errors.Join(errCommandPublishUnconfirmed, lost), fmt.Errorf("checkpoint: %w", errors.Join(errors.New("storage"), lost))} {
		if rejoinConsumer(err) {
			t.Errorf("unexpected rejoin for %v", err)
		}
	}
}

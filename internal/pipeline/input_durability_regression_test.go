package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/device"
)

func TestSecretAndJSONBInputBounds(t *testing.T) {
	if _, err := device.HashSecret(strings.Repeat("x", 73)); !errors.Is(err, contracts.ErrInvalidDeviceSecret) {
		t.Fatal("accepted overlong bcrypt secret")
	}
	for _, raw := range []string{`{"x":"\u0000"}`, `{"\u0000":1}`, `{"x":1e1000000}`, `{"x":"\ud800"}`} {
		if err := contracts.ValidateTelemetryPayload(json.RawMessage(raw)); err == nil {
			t.Errorf("accepted JSONB-incompatible payload %s", raw)
		}
	}
}

func TestOversizeCommandRejectedBeforeAcceptance(t *testing.T) {
	s := isolatedPostgresStore(t)
	raw := json.RawMessage(`{"v":"` + strings.Repeat("x", 1048430) + `"}`)
	_, err := s.CreateCommandWithKey(t.Context(), "t", "d", "oversize", raw)
	if err == nil {
		t.Fatal("oversize command committed")
	}
	var n int
	if err = s.db.QueryRow(`SELECT count(*) FROM commands`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("rejected command persisted n=%d err=%v", n, err)
	}
}

func TestKafkaRetryReturnsInitializationError(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if err := ensureKafkaTopicsUntil(ctx, []string{"127.0.0.1:1"}, KafkaTopicConfig{}, "private-init-test"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("missing setup error: %v", err)
	}
}

func TestKafkaConsumerWaitIsCancellable(t *testing.T) {
	cfg := KafkaTopicConfig{SetupTimeout: 30 * time.Millisecond}
	p, err := NewKafkaPublisher(KafkaPublisherConfig{Brokers: []string{"127.0.0.1:1"}, TopicConfig: cfg}, nil)
	if err == nil || p != nil {
		t.Fatalf("publisher started without Kafka topic guarantees: %v", err)
	}
	w := NewWorker(WorkerConfig{KafkaBrokers: []string{"127.0.0.1:1"}, TopicConfig: cfg}, nil, nil, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err = w.Run(ctx); err != nil || ctx.Err() == nil || w.telemetryReader != nil || w.commandReader != nil {
		t.Fatalf("worker started despite initialization failure: %v", err)
	}
}

func TestNearLimitAcceptedCommandPublishesToRealKafka(t *testing.T) {
	s := isolatedPostgresStore(t)
	brokers, topic := regressionKafkaTopic(t)
	_, telemetry := regressionKafkaTopic(t)
	p, err := NewKafkaPublisher(KafkaPublisherConfig{Brokers: brokers, TelemetryTopic: telemetry, CommandTopic: topic}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if p.commandWriter.AllowAutoTopicCreation || p.telemetryWriter.AllowAutoTopicCreation {
		t.Fatal("producer may auto-create unmanaged topics")
	}
	expected := strings.Repeat("x", command.MaxValueBytes-1024)
	payload := json.RawMessage(`{"v":"` + expected + `"}`)
	c, err := s.CreateCommandWithKey(t.Context(), "t", "d", "near-limit", payload)
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimCommandsForDispatchContext(t.Context(), 1, time.Minute)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim: %v %v", claimed, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err = p.PublishCommand(ctx, claimed[0]); err != nil {
		t.Fatalf("accepted command undeliverable: %v", err)
	}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: topic, Partition: 0, MinBytes: 1, MaxBytes: 2 << 20})
	defer reader.Close()
	m, err := reader.ReadMessage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(m.Value, &fields); err != nil || len(fields) != 4 || fields["payload"] != nil {
		t.Fatalf("unexpected notice fields=%d size=%d err=%v", len(fields), len(m.Value), err)
	}
	var got command.Record
	if err = json.Unmarshal(m.Value, &got); err != nil || got.Notice() != claimed[0].Notice() {
		t.Fatalf("wrong notice: err=%v", err)
	}
	stored, err := s.AdmitCommandDelivery(ctx, got, command.DeliveryLease)
	var decoded struct {
		V string `json:"v"`
	}
	if err != nil || stored.ID != c.ID || json.Unmarshal(stored.Payload, &decoded) != nil || decoded.V != expected {
		t.Fatalf("stored command changed: err=%v", err)
	}
	// A short exponent form can expand past capacity when read back from JSONB.
	expanding := json.RawMessage(`[` + strings.TrimSuffix(strings.Repeat("1e131071,", 9), ",") + `]`)
	if _, err = s.CreateCommandWithKey(t.Context(), "t", "d", "expansion", expanding); err == nil {
		t.Fatal("JSONB expansion bypassed capacity gate")
	}
	var n int
	if err = s.db.QueryRow(`SELECT count(*) FROM commands WHERE idempotency_key='expansion'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("expanding command committed: %d %v", n, err)
	}
}

func TestJSONBValidationMatchesStorageLimits(t *testing.T) {
	s := isolatedPostgresStore(t)
	for _, raw := range []string{`{"v":"\\u0000"}`, `{"v":"\ud83d\ude00"}`, `{"v":1e131071}`, `{"v":1e-16383}`, `{"v":1e131072}`, `{"v":1e-16384}`, `{"v":"\ud800"}`, `{"v":"\udc00"}`, `{"v":"\u0000"}`, `{"v":"\"\\"}`, `{"v":123456789012345678901234567890.123456789}`} {
		var stored []byte
		pgErr := s.db.QueryRow(`SELECT $1::jsonb`, raw).Scan(&stored)
		err := contracts.ValidateJSONB(json.RawMessage(raw))
		if (err == nil) != (pgErr == nil) {
			t.Errorf("raw=%q validator=%v PG=%v", raw, err, pgErr)
		}
	}
}

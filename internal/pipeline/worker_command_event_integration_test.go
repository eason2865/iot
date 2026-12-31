package pipeline

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
)

type rejectedPublishToken struct{ mqtt.Token }

func (rejectedPublishToken) WaitTimeout(time.Duration) bool { return true }
func (rejectedPublishToken) Error() error                   { return mqtt.ErrNotConnected }

type rejectedPublishClient struct {
	mqtt.Client
	calls atomic.Int64
}

func (*rejectedPublishClient) IsConnectionOpen() bool { return true }

func (c *rejectedPublishClient) Publish(string, byte, bool, interface{}) mqtt.Token {
	c.calls.Add(1)
	return rejectedPublishToken{}
}

type reconnectClient struct {
	commandTraceMQTT
	connected atomic.Bool
	calls     atomic.Int32
	checked   chan struct{}
}

func (c *reconnectClient) IsConnectionOpen() bool {
	connected := c.connected.Load()
	select {
	case c.checked <- struct{}{}:
	default:
	}
	return connected
}

func (c *reconnectClient) Publish(string, byte, bool, interface{}) mqtt.Token {
	c.calls.Add(1)
	return acceptedCommandPublish{}
}

func TestReconnectBeforeCommandAdmission(t *testing.T) {
	s := isolatedPostgresStore(t)
	brokers, topic := regressionKafkaTopic(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	writer := NewBusinessKafkaWriter(brokers, topic)
	defer writer.Close()
	cfg := kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic, MinBytes: 1, MaxBytes: 2 << 20}
	reader := kafka.NewReader(cfg)
	defer reader.Close()
	for _, scenario := range []string{"reconnect", "expired", "cancel"} {
		t.Run(scenario, func(t *testing.T) {
			if _, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil); err != nil {
				t.Fatal(err)
			}
			event := publishNotice(t, s)
			raw, _ := json.Marshal(event.Notice())
			if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte("d"), Value: raw}); err != nil {
				t.Fatal(err)
			}
			msg, err := reader.FetchMessage(ctx)
			if err != nil {
				t.Fatal(err)
			}
			client := &reconnectClient{checked: make(chan struct{}, 1)}
			w := &Worker{store: s, mqtt: client, downlink: testDownlink(client), commandReader: reader, ackTimeout: time.Minute}
			w.readiness.confirm(w.readiness.reset())
			run, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func() { done <- w.handleCommand(run, msg) }()
			waitCheck := func() {
				t.Helper()
				select {
				case <-client.checked:
				case err := <-done:
					t.Fatalf("early completion %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			waitCheck()
			generation := w.readiness.reset()
			client.connected.Store(true)
			waitCheck()
			var attempts int
			readAttempts := func() int {
				if err := s.db.QueryRow("SELECT delivery_attempt FROM commands WHERE id=$1", event.ID).Scan(&attempts); err != nil {
					t.Fatal(err)
				}
				return attempts
			}
			if readAttempts() != 0 || client.calls.Load() != 0 {
				t.Fatal("delivery before subscriptions ready")
			}
			if scenario == "expired" {
				if _, err = s.db.Exec("UPDATE commands SET expires_at=now()-interval '1 second',created_at=now()-interval '1 hour' WHERE id=$1", event.ID); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "cancel" {
				stop()
			} else {
				w.readiness.confirm(generation)
			}
			select {
			case err := <-done:
				if scenario == "cancel" {
					if !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			want := 0
			if scenario == "reconnect" {
				want = 1
			}
			if readAttempts() != want || int(client.calls.Load()) != want {
				t.Fatalf("attempts=%d calls=%d", attempts, client.calls.Load())
			}
			lag, err := consumerLag(ctx, &kafka.Client{Addr: kafka.TCP(brokers...)}, cfg)
			var wantLag int64
			if scenario == "cancel" {
				wantLag = 1
			}
			if err != nil || lag != wantLag {
				t.Fatalf("lag=%d err=%v", lag, err)
			}
		})
	}
}

func TestInvalidEventRejectedAndMQTTFailureKeepsAdmission(t *testing.T) {
	for _, attempt := range []int{-1, 0, 1, 2} {
		t.Run(fmt.Sprint(attempt), func(t *testing.T) {
			s := isolatedPostgresStore(t)
			brokers, topic := regressionKafkaTopic(t)
			_, dlq := regressionKafkaTopic(t)
			cmd, err := s.CreateCommandWithKey(t.Context(), "t", "d", "", json.RawMessage(`{"switch":"on"}`))
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.db.Exec(`UPDATE commands SET status='published',dispatch_attempts=2,notification_published_at=now() WHERE id=$1`, cmd.ID); err != nil {
				t.Fatal(err)
			}
			cmd.DispatchAttempts = attempt
			cmd.Status = contracts.CommandStatusPublished
			raw, err := json.Marshal(cmd.Notice())
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			writer := newDeadLetterWriter(brokers, topic)
			defer writer.Close()
			if err = writer.WriteMessages(ctx, kafka.Message{Value: raw}); err != nil {
				t.Fatal(err)
			}
			reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic + "-worker", StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 2 << 20})
			defer reader.Close()
			dlqWriter := newDeadLetterWriter(brokers, dlq)
			defer dlqWriter.Close()
			mqttClient := &rejectedPublishClient{}
			worker := &Worker{store: s, mqtt: mqttClient, downlink: testDownlink(mqttClient), commandReader: reader, dlqWriter: dlqWriter}
			worker.readiness.confirm(worker.readiness.reset())
			done := make(chan error, 1)
			go func() {
				defer func() {
					if p := recover(); p != nil {
						done <- fmt.Errorf("consumer panic: %v", p)
					}
				}()
				done <- worker.consumeCommands(ctx)
			}()
			dlqReader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: dlq, Partition: 0, MinBytes: 1, MaxBytes: 2 << 20})
			defer dlqReader.Close()
			defer cancel()
			type result struct {
				message kafka.Message
				err     error
			}
			received := make(chan result, 1)
			go func() { m, e := dlqReader.ReadMessage(ctx); received <- result{m, e} }()
			select {
			case err := <-done:
				t.Fatalf("consumer stopped before quarantining event: %v", err)
			case r := <-received:
				if r.err != nil {
					t.Fatal(r.err)
				}
				var letter DeadLetter
				if err = json.Unmarshal(r.message.Value, &letter); err != nil {
					t.Fatal(err)
				}
				wantStage := contracts.StageCommandMQTT
				if attempt <= 0 {
					wantStage = contracts.StageCommandDecode
				}
				if letter.Stage != wantStage || letter.ValueBase64 != base64.StdEncoding.EncodeToString(raw) {
					t.Fatalf("incorrect DLQ: %+v", letter)
				}
			}
			var state string
			var admitted bool
			if err = s.db.QueryRow(`SELECT status,delivery_lease_until>NOW() IS TRUE FROM commands WHERE id=$1`, cmd.ID).Scan(&state, &admitted); err != nil {
				t.Fatal(err)
			}
			if attempt <= 0 {
				if mqttClient.calls.Load() != 0 || state != "published" {
					t.Fatalf("invalid event delivered: calls=%d state=%s", mqttClient.calls.Load(), state)
				}
			} else if mqttClient.calls.Load() != 1 || state != "published" || !admitted {
				t.Fatalf("failed publish must retain admission: calls=%d state=%s active=%t", mqttClient.calls.Load(), state, admitted)
			}
			cancel()
			select {
			case err := <-done:
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("consumer did not stop")
			}
		})
	}
}

// Lose the first offset commit after MQTT publish. The next reader must start
// from Kafka's group offset and the replay must not publish a second time.
type lostCoordinator struct{ *kafka.Reader }

func (lostCoordinator) CommitMessages(context.Context, ...kafka.Message) error {
	return kafka.NotCoordinatorForGroup
}

func TestCommandRejoinsAfterCoordinatorLoss(t *testing.T) {
	s := isolatedPostgresStore(t)
	brokers, topic := regressionKafkaTopic(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	writer := NewBusinessKafkaWriter(brokers, topic)
	defer writer.Close()
	if _, err := s.CreateCommandWithKey(ctx, "t", "d", "recover-command", nil); err != nil {
		t.Fatal(err)
	}
	event := publishNotice(t, s)
	raw, _ := json.Marshal(event.Notice())
	if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte("d"), Value: raw}); err != nil {
		t.Fatal(err)
	}
	cfg := kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic, StartOffset: kafka.FirstOffset, MaxWait: time.Second}
	client := &reconnectClient{checked: make(chan struct{}, 1)}
	client.connected.Store(true)
	w := &Worker{store: s, mqtt: client, downlink: testDownlink(client), commandReader: lostCoordinator{kafka.NewReader(cfg)}, ackTimeout: time.Minute}
	w.readiness.confirm(w.readiness.reset())
	done := make(chan error, 1)
	go func() { done <- w.consumeCommands(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
		_ = w.commandReader.Close()
	}()
	k := &kafka.Client{Addr: kafka.TCP(brokers...)}
	for ctx.Err() == nil {
		if lag, err := consumerLag(ctx, k, cfg); err == nil && lag == 0 && client.calls.Load() > 0 {
			var attempts int
			if err := s.db.QueryRow("SELECT delivery_attempt FROM commands WHERE id=$1", event.ID).Scan(&attempts); err != nil || attempts != 1 || client.calls.Load() != 1 {
				t.Fatalf("deliveries=%d MQTT publishes=%d err=%v", attempts, client.calls.Load(), err)
			}
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("command group did not recover")
}

func TestProcessingCoordinatorLossReplaysOnlyUncommittedOffsets(t *testing.T) {
	brokers, topic := regressionKafkaTopic(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	writer := NewBusinessKafkaWriter(brokers, topic)
	defer writer.Close()
	if err := writer.WriteMessages(ctx, kafka.Message{Value: []byte("a")}, kafka.Message{Value: []byte("b")}, kafka.Message{Value: []byte("c")}); err != nil {
		t.Fatal(err)
	}
	cfg := kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic, StartOffset: kafka.FirstOffset, MaxWait: time.Second}
	w := Worker{telemetryReader: kafka.NewReader(cfg)}
	defer func() { _ = w.telemetryReader.Close() }()
	var offsets []int64
	err := w.consume(ctx, &w.telemetryReader, "telemetry", 1, func(run context.Context, batch []kafka.Message) error {
		msg := batch[0]
		offsets = append(offsets, msg.Offset)
		if len(offsets) == 2 {
			return fmt.Errorf("handle failed: %w", kafka.NotCoordinatorForGroup)
		}
		if err := w.telemetryReader.CommitMessages(run, msg); err != nil {
			return err
		}
		if msg.Offset == 2 {
			cancel()
		}
		return nil
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if !slices.Equal(offsets, []int64{0, 1, 1, 2}) {
		t.Fatalf("offsets %v", offsets)
	}
}

package pipeline

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"

	"iot/internal/command"
	"iot/internal/telemetry"
)

type blockingBridgePublisher struct{ entered, release chan struct{} }

func (p *blockingBridgePublisher) PublishTelemetry(context.Context, telemetry.Record) error {
	close(p.entered)
	<-p.release
	return nil
}

func (*blockingBridgePublisher) PublishCommand(context.Context, command.Record) error { return nil }

func TestBridgeDoesNotAcknowledgeBeforeKafkaPersistence(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	pub := &blockingBridgePublisher{entered: make(chan struct{}), release: make(chan struct{})}
	bridge := NewMQTTBridge(MQTTBridgeConfig{BrokerURL: "tcp://" + listener.Addr().String(), ClientID: "bridge-test"}, pub, nil)
	brokerResult := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			brokerResult <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		if _, err = packets.ReadPacket(conn); err == nil {
			err = packets.NewControlPacket(packets.Connack).Write(conn)
		}
		if err != nil {
			brokerResult <- err
			return
		}
		packet, err := packets.ReadPacket(conn)
		if err != nil {
			brokerResult <- err
			return
		}
		suback := packets.NewControlPacket(packets.Suback).(*packets.SubackPacket)
		suback.MessageID = packet.(*packets.SubscribePacket).MessageID
		suback.ReturnCodes = []byte{1}
		if err = suback.Write(conn); err != nil {
			brokerResult <- err
			return
		}
		message := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
		message.Qos = 1
		message.MessageID = 42
		message.TopicName = "tenant/t/device/d/telemetry"
		message.Payload, _ = json.Marshal(map[string]any{"msgId": "m", "tenantId": "t", "deviceId": "d", "ts": time.Now().UnixMilli(), "type": "telemetry", "version": "v1", "payload": map[string]any{}})
		if err = message.Write(conn); err != nil {
			brokerResult <- err
			return
		}
		<-pub.entered
		_ = conn.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
		packet, err = packets.ReadPacket(conn)
		if err == nil {
			brokerResult <- fmt.Errorf("received %T before Kafka persisted the telemetry", packet)
			close(pub.release)
			return
		}
		if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
			brokerResult <- err
			close(pub.release)
			return
		}
		close(pub.release)
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		packet, err = packets.ReadPacket(conn)
		if err == nil {
			if ack, ok := packet.(*packets.PubackPacket); !ok || ack.MessageID != 42 {
				err = fmt.Errorf("expected PUBACK 42, got %v", packet)
			}
		}
		brokerResult <- err
		_, _ = packets.ReadPacket(conn)
	}()
	token := bridge.client.Connect()
	if !token.WaitTimeout(time.Second) || token.Error() != nil {
		t.Fatalf("connect: %v", token.Error())
	}
	defer bridge.client.Disconnect(100)
	if err := <-brokerResult; err != nil {
		t.Fatal(err)
	}
}

func TestBridgeRejectsQoSZeroSubscription(t *testing.T) {
	for _, prefix := range []string{"", "$share/iot-telemetry/"} {
		t.Run(prefix, func(t *testing.T) { testBridgeRejectsQoSZeroSubscription(t, prefix) })
	}
}

func testBridgeRejectsQoSZeroSubscription(t *testing.T, prefix string) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		if _, err = packets.ReadPacket(conn); err != nil {
			return
		}
		if err = packets.NewControlPacket(packets.Connack).Write(conn); err != nil {
			return
		}
		packet, err := packets.ReadPacket(conn)
		if err != nil {
			return
		}
		ack := packets.NewControlPacket(packets.Suback).(*packets.SubackPacket)
		ack.MessageID = packet.(*packets.SubscribePacket).MessageID
		ack.ReturnCodes = []byte{0}
		_ = ack.Write(conn)
		_, _ = packets.ReadPacket(conn)
	}()
	bridge := NewMQTTBridge(MQTTBridgeConfig{BrokerURL: "tcp://" + listener.Addr().String(), TopicFilter: prefix + "tenant/+/device/+/telemetry"}, noopPublisher{}, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	if err = bridge.Run(ctx); err == nil || !strings.Contains(err.Error(), "requires QoS 1") {
		t.Fatalf("expected fatal QoS 0 rejection, got %v", err)
	}
}

type bridgeMessage struct {
	payload []byte
	acked   atomic.Int32
}

func (*bridgeMessage) Duplicate() bool   { return false }
func (*bridgeMessage) Qos() byte         { return 1 }
func (*bridgeMessage) Retained() bool    { return false }
func (*bridgeMessage) Topic() string     { return "tenant/t/device/d/telemetry" }
func (*bridgeMessage) MessageID() uint16 { return 42 }
func (m *bridgeMessage) Payload() []byte { return m.payload }
func (m *bridgeMessage) Ack()            { m.acked.Add(1) }
func telemetryBridgeMessage(t *testing.T) *bridgeMessage {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"msgId": "durable-m", "tenantId": "t", "deviceId": "d", "ts": time.Now().UnixMilli(), "type": "telemetry", "version": "v1", "payload": map[string]any{"temperature": 23}})
	if err != nil {
		t.Fatal(err)
	}
	return &bridgeMessage{payload: payload}
}

type failedBridgePublisher struct{}

func (failedBridgePublisher) PublishTelemetry(context.Context, telemetry.Record) error {
	return errors.New("Kafka unavailable")
}

func (failedBridgePublisher) PublishCommand(context.Context, command.Record) error {
	return errors.New("Kafka unavailable")
}

func TestBridgeInboxSurvivesKafkaAndDLQFailure(t *testing.T) {
	store := isolatedPostgresStore(t)
	bridge := NewMQTTBridge(MQTTBridgeConfig{BrokerURL: "tcp://127.0.0.1:1", AdmitTelemetry: store.AdmitTelemetryContext}, failedBridgePublisher{}, nil)
	defer bridge.stop()
	msg := telemetryBridgeMessage(t)
	bridge.processMessage(msg, true)
	if msg.acked.Load() != 1 {
		t.Fatalf("durable inbox was not acknowledged: %d", msg.acked.Load())
	}
	rows, _, err := store.ClaimUnwrittenTelemetry(t.Context(), 0, 0, []string{"t"}, 10)
	if err != nil || len(rows) != 1 || rows[0].MsgID != "durable-m" {
		t.Fatalf("message not available for compensation: %+v %v", rows, err)
	}
	select {
	case err := <-bridge.errCh:
		t.Fatalf("durable message incorrectly failed ingestor: %v", err)
	default:
	}
}

func TestBridgeDoesNotAckWhenNoSinkIsDurable(t *testing.T) {
	bridge := NewMQTTBridge(MQTTBridgeConfig{BrokerURL: "tcp://127.0.0.1:1"}, failedBridgePublisher{}, nil)
	defer bridge.stop()
	msg := telemetryBridgeMessage(t)
	bridge.processMessage(msg, true)
	if msg.acked.Load() != 0 {
		t.Fatal("message acknowledged with neither Kafka nor DLQ persistence")
	}
	select {
	case <-bridge.errCh:
	default:
		t.Fatal("undurable delivery did not fail ingestor")
	}
}

func TestBridgeShutdownDrainsPendingPublish(t *testing.T) {
	pub := &blockingBridgePublisher{entered: make(chan struct{}), release: make(chan struct{})}
	bridge := NewMQTTBridge(MQTTBridgeConfig{BrokerURL: "tcp://127.0.0.1:1"}, pub, nil)
	msg := telemetryBridgeMessage(t)
	bridge.pending.Add(1)
	go func() { defer bridge.pending.Done(); bridge.processMessage(msg, true) }()
	<-pub.entered
	stopped := make(chan struct{})
	go func() { bridge.stop(); close(stopped) }()
	select {
	case <-stopped:
		t.Fatal("stop returned before pending publish completed")
	case <-time.After(50 * time.Millisecond):
	}
	close(pub.release)
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("drain never completed")
	}
	if msg.acked.Load() != 1 {
		t.Fatal("drained message was not acknowledged")
	}
}

func TestBridgeRetriesInboxWhileKafkaIsStarting(t *testing.T) {
	var receipts []time.Time
	admit := func(_ context.Context, rec telemetry.Record) telemetry.Admission {
		if len(receipts) == 0 {
			rec.ReceivedAt = time.Now().UTC()
			rec.ActivationVersion = 3
		}
		if rec.ActivationVersion != 3 {
			return telemetry.Admission{Outcome: telemetry.Invalid, Err: errors.New("lost activation on retry")}
		}
		receipts = append(receipts, rec.ReceivedAt)
		if len(receipts) == 1 {
			return telemetry.Admission{Outcome: telemetry.Retry, Record: rec, Err: context.DeadlineExceeded}
		}
		return telemetry.Admission{Outcome: telemetry.Stored, Record: rec}
	}
	b := NewMQTTBridge(MQTTBridgeConfig{
		BrokerURL: "tcp://127.0.0.1:1", AdmitTelemetry: admit,
		PreparePublisher: func(context.Context) error { return nil },
	}, noopPublisher{}, nil)
	defer b.stop()
	msg := telemetryBridgeMessage(t)
	done := make(chan struct{})
	go func() { defer close(done); b.processMessage(msg, true) }()
	select {
	case <-done:
		if len(receipts) != 2 || receipts[0].IsZero() || !receipts[0].Equal(receipts[1]) || msg.acked.Load() != 1 {
			t.Fatalf("receive times=%v ACKs=%d", receipts, msg.acked.Load())
		}
	case <-time.After(3 * time.Second):
		b.cancel()
		<-done
		t.Fatalf("inbox was not retried: %d attempts, %d ACKs", len(receipts), msg.acked.Load())
	}
}

func TestBridgeNormalReceiptBehindColdDeadLetters(t *testing.T) {
	s := isolatedPostgresStore(t)
	b := NewMQTTBridge(MQTTBridgeConfig{BrokerURL: "tcp://localhost:1", PublishConcurrency: 1, DeadLetters: s, AdmitTelemetry: s.AdmitTelemetryContext, PreparePublisher: func(context.Context) error { return nil }}, noopPublisher{}, nil)
	defer b.stop()
	valid := telemetryBridgeMessage(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 3 {
			b.handleMessage(nil, &bridgeMessage{payload: []byte("incomplete")})
		}
		b.handleMessage(nil, valid)
		b.pending.Wait()
	}()
	select {
	case <-done:
		if valid.acked.Load() != 1 {
			t.Fatal("valid delivery was not acknowledged")
		}
	case <-time.After(3 * time.Second):
		b.cancel()
		<-done
		t.Fatal("dead letters blocked a valid delivery while Kafka was offline")
	}
}

func TestMQTTDeadLetterPreservesReceiptAcrossDelayedFailure(t *testing.T) {
	s := isolatedPostgresStore(t)
	at := time.Now().UTC().Add(-30 * time.Second)
	b := NewMQTTBridge(MQTTBridgeConfig{BrokerURL: "tcp://127.0.0.1:1", DeadLetters: s, AdmitTelemetry: func(ctx context.Context, r telemetry.Record) telemetry.Admission {
		r.ReceivedAt = at
		return telemetry.Admission{Outcome: telemetry.Retry, Record: r, Err: context.DeadlineExceeded}
	}}, failedBridgePublisher{}, nil)
	defer b.stop()
	msg := telemetryBridgeMessage(t)
	b.processMessage(msg, true)
	var body []byte
	if err := s.db.QueryRow("SELECT body FROM mqtt_dead_letter_outbox").Scan(&body); err != nil || msg.acked.Load() != 1 {
		t.Fatal(err)
	}
	var item DeadLetter
	if err := json.Unmarshal(body, &item); err != nil {
		t.Fatal(err)
	}
	value, err := base64.StdEncoding.DecodeString(item.ValueBase64)
	if err != nil {
		t.Fatal(err)
	}
	event, err := ReplayKafkaMessage(item, value, "iot.telemetry")
	if err != nil {
		t.Fatal(err)
	}
	rec, err := telemetry.Decode(event.Value)
	if err != nil || !rec.ReceivedAt.Equal(at) || !rec.Backfill || item.OccurredAt == item.ReceivedAt {
		t.Fatal(rec, err)
	}
}

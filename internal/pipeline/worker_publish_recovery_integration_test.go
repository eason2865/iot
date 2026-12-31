package pipeline

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
	"github.com/segmentio/kafka-go"

	"iot/internal/command"
	"iot/internal/contracts"
)

func readRecoveryPacket[P packets.ControlPacket](t *testing.T, conn net.Conn) P {
	t.Helper()
	packet, err := packets.ReadPacket(conn)
	p, ok := packet.(P)
	if err != nil || !ok {
		t.Fatalf("expected %T, got %T: %v", p, packet, err)
	}
	return p
}

func writeRecoveryPacket(t *testing.T, conn net.Conn, packet packets.ControlPacket) {
	t.Helper()
	if err := packet.Write(conn); err != nil {
		t.Fatalf("writing %T: %v", packet, err)
	}
}

func TestWorkerRecoversAfterMissingCommandPUBACK(t *testing.T) {
	s := isolatedPostgresStore(t)
	brokers, commands := regressionKafkaTopic(t)
	_, telemetry := regressionKafkaTopic(t)
	_, dlq := regressionKafkaTopic(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	writer := NewBusinessKafkaWriter(brokers, commands)
	defer writer.Close()
	notice := func() (string, kafka.Message) {
		t.Helper()
		if _, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil); err != nil {
			t.Fatal(err)
		}
		event := publishNotice(t, s)
		value, err := json.Marshal(event.Notice())
		if err != nil {
			t.Fatal(err)
		}
		return event.ID, kafka.Message{Key: []byte("d"), Value: value}
	}
	firstID, first := notice()
	if err := writer.WriteMessages(ctx, first); err != nil {
		t.Fatal(err)
	}

	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	deadline, _ := ctx.Deadline()
	_ = listener.SetDeadline(deadline)
	accept := func() (string, net.Conn) {
		t.Helper()
		conn, err := listener.Accept()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		_ = conn.SetDeadline(deadline)
		connect := readRecoveryPacket[*packets.ConnectPacket](t, conn)
		if !connect.CleanSession {
			t.Fatal("new connection requested a persistent MQTT session")
		}
		writeRecoveryPacket(t, conn, packets.NewControlPacket(packets.Connack))
		return connect.ClientIdentifier, conn
	}
	const clientID = "publish-recovery"
	w := NewWorker(WorkerConfig{
		KafkaBrokers: brokers, KafkaGroupID: commands, CommandTopic: commands, TelemetryTopic: telemetry, DLQTopic: dlq,
		MQTTBrokerURL: "tcp://" + listener.Addr().String(), MQTTClientID: clientID, ShadowStore: s,
	}, s, nil, nil)
	done := make(chan error, 1)
	go func() {
		done <- w.Run(ctx)
		listener.Close() // Interrupt Accept if the worker exits early.
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("worker stopped: %v", err)
		}
	}()

	var control, downlink net.Conn
	for range 2 {
		id, conn := accept()
		switch id {
		case clientID:
			control = conn
			for _, topic := range append([]string{contracts.AckTopicFilter}, w.shadowSubscriptions()...) {
				sub := readRecoveryPacket[*packets.SubscribePacket](t, conn)
				if len(sub.Topics) != 1 || sub.Topics[0] != topic {
					t.Fatalf("expected subscription to %s, got %v", topic, sub.Topics)
				}
				granted := packets.NewControlPacket(packets.Suback).(*packets.SubackPacket)
				granted.MessageID, granted.ReturnCodes = sub.MessageID, []byte{1}
				writeRecoveryPacket(t, conn, granted)
			}
		case clientID + "-downlink":
			downlink = conn
		default:
			t.Fatalf("unexpected MQTT client %q", id)
		}
	}
	if control == nil || downlink == nil {
		t.Fatal("expected separate subscription and downlink connections")
	}
	readCommand := func(conn net.Conn, want string) uint16 {
		t.Helper()
		msg := readRecoveryPacket[*packets.PublishPacket](t, conn)
		var cmd command.Downlink
		if err := json.Unmarshal(msg.Payload, &cmd); err != nil || cmd.ID != want || msg.TopicName != "tenant/t/device/d/command" || msg.Qos != 1 {
			t.Fatalf("expected command %s, got %s on %s QoS %d: %v", want, cmd.ID, msg.TopicName, msg.Qos, err)
		}
		return msg.MessageID
	}

	// Withhold PUBACK. The worker must retire this connection without replaying
	// the packet, even though the device may already have executed the command.
	readCommand(downlink, firstID)
	packet, err := packets.ReadPacket(downlink)
	if _, ok := packet.(*packets.DisconnectPacket); ok {
		packet, err = packets.ReadPacket(downlink)
	}
	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected old publisher to close, got %T: %v", packet, err)
	}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: dlq, Partition: 0})
	defer reader.Close()
	diagnostic, err := reader.ReadMessage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var letter DeadLetter
	if err := json.Unmarshal(diagnostic.Value, &letter); err != nil || letter.Stage != contracts.StageCommandMQTT ||
		letter.ValueBase64 != base64.StdEncoding.EncodeToString(first.Value) || !strings.Contains(letter.Error, errCommandPublishUnconfirmed.Error()) {
		t.Fatalf("invalid MQTT diagnostic: %+v err=%v", letter, err)
	}

	// Replay the same Kafka notice ahead of a new command on the same partition.
	// Only the second command may pass the admission check.
	secondID, second := notice()
	if err := writer.WriteMessages(ctx, first, second); err != nil {
		t.Fatal(err)
	}
	id, replacement := accept()
	if id != clientID+"-downlink" {
		t.Fatalf("unexpected MQTT reconnect by %q", id)
	}
	puback := packets.NewControlPacket(packets.Puback).(*packets.PubackPacket)
	puback.MessageID = readCommand(replacement, secondID)
	writeRecoveryPacket(t, replacement, puback)
	client := &kafka.Client{Addr: kafka.TCP(brokers...)}
	group := kafka.ReaderConfig{Topic: commands, GroupID: commands + "-command"}
	for {
		lag, err := consumerLag(ctx, client, group)
		if err == nil && lag == 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("worker did not commit the command partition: lag=%d err=%v", lag, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	var leased bool
	if err := s.db.QueryRowContext(ctx, `SELECT status='published' AND delivery_attempt=1 AND delivery_lease_until>now()
		FROM commands WHERE id=$1`, firstID).Scan(&leased); err != nil || !leased {
		t.Fatalf("first command lost its admission lease: %v", err)
	}

	// The original ACK and shadow session must still process a device result.
	result := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
	result.Qos, result.MessageID, result.TopicName = 1, 42, "tenant/t/device/d/ack"
	result.Payload, _ = json.Marshal(command.AckMessage{CommandID: secondID, TenantID: "t", DeviceID: "d", Status: "acked"})
	writeRecoveryPacket(t, control, result)
	// The MQTT and application receipts have no ordering contract.
	var acknowledged, confirmed bool
	for range 2 {
		switch p := readRecoveryPacket[packets.ControlPacket](t, control).(type) {
		case *packets.PubackPacket:
			acknowledged = p.MessageID == result.MessageID
		case *packets.PublishPacket:
			var body contracts.CommandReceipt
			confirmed = p.TopicName == "tenant/t/device/d/ack-receipt" && p.Qos == 1 &&
				json.Unmarshal(p.Payload, &body) == nil && body.CommandID == secondID
			puback.MessageID = p.MessageID
			writeRecoveryPacket(t, control, puback)
		}
	}
	if !acknowledged || !confirmed {
		t.Fatalf("device result PUBACK=%t business receipt=%t", acknowledged, confirmed)
	}
}

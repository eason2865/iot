package console

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/kafkaclient"
	"iot/internal/kafkatest"
	"iot/internal/pipeline"
	"iot/internal/runtimeconfig"
)

func TestDeadLetterScanHandlesOutOfOrderTimes(t *testing.T) {
	brokers := runtimeconfig.SplitCSV(os.Getenv("IOT_KAFKA_TEST_BROKERS"))
	if len(brokers) == 0 {
		t.Skip("set IOT_KAFKA_TEST_BROKERS")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	b := letterBroker{brokers: brokers, topic: fmt.Sprintf("iot-window-%d", time.Now().UnixNano()), telemetry: "telemetry", commands: "commands"}
	client := &kafka.Client{Transport: kafkaclient.Transport(), Addr: kafka.TCP(brokers...)}
	created, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: []kafka.TopicConfig{{Topic: b.topic, NumPartitions: 1, ReplicationFactor: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := created.Errors[b.topic]; err != nil {
		t.Fatal(err)
	}
	defer client.DeleteTopics(ctx, &kafka.DeleteTopicsRequest{Topics: []string{b.topic}})
	if err := kafkatest.WaitForTopic(ctx, client, b.topic); err != nil {
		t.Fatal(err)
	}
	writer := pipeline.NewBusinessKafkaWriter(brokers, b.topic)
	defer writer.Close()
	now := time.Now().UTC().Truncate(time.Millisecond)
	s := alertScope{Service: "device-worker", At: now}
	raw, _ := json.Marshal(pipeline.DeadLetter{SourceTopic: b.telemetry, Stage: contracts.StageTelemetryDecode, OccurredAt: now.Format(time.RFC3339Nano)})
	write := func(times ...time.Time) {
		t.Helper()
		var batch []kafka.Message
		for _, stamp := range times {
			batch = append(batch, kafka.Message{Time: stamp, Value: raw})
		}
		if err := writer.WriteMessages(ctx, batch...); err != nil {
			t.Fatal(err)
		}
	}
	check := func(n int, partial bool) {
		t.Helper()
		rows, truncated, err := b.list(ctx, s, "t")
		if err != nil || len(rows) != n || truncated != partial {
			t.Fatalf("rows=%v partial=%v err=%v", rows, truncated, err)
		}
	}
	write(now.Add(time.Second))
	check(0, false)
	write(now, s.start(), s.start().Add(-time.Millisecond))
	check(2, false)
	// A worker may crash between publishing and marking a rejection.
	s.Stage = contracts.StageTelemetryTDengine
	for i, id := range []string{"same", "same", "different"} {
		env := contracts.Envelope{TenantID: "t", DeviceID: "d", MsgID: id}
		payload, _ := json.Marshal(env)
		item := pipeline.DeadLetter{SourceTopic: b.telemetry, SourceOffset: int64(i), Stage: s.Stage, Error: "invalid_field", OccurredAt: now.Format(time.RFC3339Nano), ValueBase64: base64.StdEncoding.EncodeToString(payload)}
		item.EventID = item.QuarantineID(env)
		raw, _ = json.Marshal(item)
		write(now)
	}
	check(2, false)
	s.Stage = contracts.StageTelemetryDecode
	late := make([]time.Time, 122)
	for i := range late {
		late[i] = now.Add(time.Second)
	}
	write(late...)
	check(2, true)
}

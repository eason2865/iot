package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/platform"
)

func TestE2EBatchReplaySkipsPermanentRecords(t *testing.T) {
	if os.Getenv("IOT_E2E") == "" {
		t.Skip("requires Kafka and the release CLI")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	broker := splitCSV(os.Getenv("KAFKA_BROKERS"))[0]
	conn, err := kafka.DialContext(ctx, "tcp", broker)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	topic := fmt.Sprintf("batch-%d", time.Now().UnixNano())
	target := topic + "-target"
	if err = conn.CreateTopics(kafka.TopicConfig{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}, kafka.TopicConfig{Topic: target, NumPartitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	writer := kafka.Writer{Addr: kafka.TCP(broker), Topic: topic, RequiredAcks: kafka.RequireAll, BatchSize: 1}
	defer writer.Close()
	for _, stage := range []string{platform.StageMQTTDecode, platform.StageMQTTIdentity, platform.StageCommandMQTT} {
		body, err := json.Marshal(platform.DeadLetter{SourceTopic: target, Stage: stage, ValueBase64: base64.StdEncoding.EncodeToString([]byte("{}"))})
		if err != nil {
			t.Fatal(err)
		}
		if err = writer.WriteMessages(ctx, kafka.Message{Value: body}); err != nil {
			t.Fatal(err)
		}
	}
	run := func(want string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "dlq-replay", append([]string{"-brokers", broker, "-topic", topic, "-limit", "1", "-idle-timeout", "6s"}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(out), want) {
			t.Fatalf("CLI output=%s err=%v want=%s", out, err, want)
		}
	}
	run("planned=1 replayed=0 skipped=2 dryRun=true", "-dry-run")
	run("planned=1 replayed=1 skipped=2 dryRun=false")
	run("scanned=0 planned=0 replayed=0")
}

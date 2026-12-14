package main

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/platform"
)

func TestE2EBatchReplaySkipsPermanentRecords(t *testing.T) {
	if os.Getenv("IOT_E2E") == "" {
		t.Skip("requires Kafka and the release CLI")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	broker := splitCSV(os.Getenv("KAFKA_BROKERS"))[0]
	conn, err := kafka.DialContext(ctx, "tcp", broker)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	topic := fmt.Sprintf("batch-%d", time.Now().UnixNano())
	target := topic + "-target"
	if err = conn.CreateTopics(kafka.TopicConfig{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}, kafka.TopicConfig{Topic: target, NumPartitions: 3, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	writer := kafka.Writer{Addr: kafka.TCP(broker), Topic: topic, RequiredAcks: kafka.RequireAll, BatchSize: 1}
	defer writer.Close()
	const recoverable = `{"id":"replay","tenantId":"t","deviceId":"meter"}`
	for _, record := range []struct{ stage, value string }{
		{contracts.StageMQTTDecode, "{}"},
		{contracts.StageMQTTIdentity, "{}"},
		{contracts.StageCommandDecode, "not JSON"},
		{contracts.StageCommandDecode, `{"dispatchAttempts":-1}`},
		{contracts.StageCommandMQTT, recoverable},
	} {
		body, err := json.Marshal(platform.DeadLetter{SourceTopic: target, Stage: record.stage, ValueBase64: base64.StdEncoding.EncodeToString([]byte(record.value))})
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
	run("planned=1 replayed=0 skipped=4 dryRun=true", "-dry-run")
	run("planned=1 replayed=1 skipped=4 dryRun=false")
	run("scanned=0 planned=0 replayed=0")
	partition := (&kafka.Hash{}).Balance(kafka.Message{Key: []byte("meter")}, 0, 1, 2)
	if partition == 0 {
		t.Fatal("fixture must exercise a nonzero partition")
	}
	dest, err := kafka.DialLeader(ctx, "tcp", broker, target, partition)
	if err != nil {
		t.Fatal(err)
	}
	defer dest.Close()
	if deadline, ok := ctx.Deadline(); ok {
		dest.SetDeadline(deadline)
	}
	if n, err := dest.ReadLastOffset(); err != nil || n != 1 {
		t.Fatalf("destination end offset=%d want 1: %v", n, err)
	}
	msg, err := dest.ReadMessage(1 << 20)
	if err != nil || string(msg.Value) != recoverable || string(msg.Key) != "meter" {
		t.Fatalf("republished payload=%q err=%v", msg.Value, err)
	}

	// Missing, unattempted and conflicting ACKs precede one recoverable ACK
	// on the same partition.
	store, err := platform.OpenPostgresStore(os.Getenv("POSTGRES_DSN"), time.Minute, false)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	tenant := topic
	if _, err = store.CreateTenantContext(ctx, platform.Tenant{ID: tenant, Name: tenant}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.CreateDeviceContext(ctx, platform.Device{TenantID: tenant, DeviceID: "d", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	rawMissing, err := json.Marshal(platform.CommandAckMessage{CommandID: "missing", TenantID: tenant, DeviceID: "d", Status: "acked"})
	if err != nil {
		t.Fatal(err)
	}
	missing, err := json.Marshal(platform.DeadLetter{SourceTopic: "tenant/" + tenant + "/device/d/ack", Stage: contracts.StageCommandAck, ValueBase64: base64.StdEncoding.EncodeToString(rawMissing)})
	if err != nil {
		t.Fatal(err)
	}
	if err = writer.WriteMessages(ctx, kafka.Message{Value: missing}); err != nil {
		t.Fatal(err)
	}
	// The live dispatcher runs during this suite. Keep it from admitting these
	// fixtures independently while the CLI replays the partition.
	db, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var ids []string
	for i := range 3 {
		cmd := platform.Command{ID: fmt.Sprintf("%s-%d", tenant, i), TenantID: tenant, DeviceID: "d"}
		if _, err := db.ExecContext(ctx, `INSERT INTO commands(id,tenant_id,device_id,status,next_dispatch_at)
 VALUES ($1,$2,'d','created',now()+interval '1 hour')`, cmd.ID, tenant); err != nil {
			t.Fatal(err)
		}
		if i > 0 {
			if _, err = store.AdmitCommandDelivery(ctx, cmd, time.Minute); err != nil {
				t.Fatal(err)
			}
		}
		if i == 1 {
			if _, err = store.AckCommandResultContext(ctx, cmd.ID, tenant, "d", contracts.CommandResult{Status: contracts.CommandStatusFailed, ErrorCode: "FAULT"}); err != nil {
				t.Fatal(err)
			}
		}
		raw, err := json.Marshal(platform.CommandAckMessage{CommandID: cmd.ID, TenantID: tenant, DeviceID: "d", Status: "acked"})
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(platform.DeadLetter{SourceTopic: "tenant/" + tenant + "/device/d/ack", Stage: contracts.StageCommandAck, ValueBase64: base64.StdEncoding.EncodeToString(raw)})
		if err != nil {
			t.Fatal(err)
		}
		if err = writer.WriteMessages(ctx, kafka.Message{Value: body}); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, cmd.ID)
	}
	run("planned=1 replayed=1 skipped=3 dryRun=false")
	run("scanned=0 planned=0 replayed=0")
	pending, err := store.GetCommandContext(ctx, ids[0])
	if err != nil || pending.Result != nil || pending.Status != contracts.CommandStatusCreated {
		t.Fatalf("unexpected result before admission: %v err=%v", pending, err)
	}
	ids = ids[1:]
	for i, want := range []contracts.CommandStatus{contracts.CommandStatusFailed, contracts.CommandStatusAcked} {
		got, err := store.GetCommandContext(ctx, ids[i])
		if err != nil || got.Result == nil || got.Result.Status != want {
			t.Fatalf("command %s result=%v want %s err=%v", ids[i], got.Result, want, err)
		}
	}
}

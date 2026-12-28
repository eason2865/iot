package main

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/kafkatest"
	"iot/internal/pgstore"
	"iot/internal/pipeline"
	"iot/internal/runtimeconfig"
)

// Model one issued notification without racing the release stack's live
// dispatcher or consuming another test's pending commands.
func dispatchedFixture(t *testing.T, db *sql.DB, tenant, id string) command.Record {
	t.Helper()
	cmd := command.Record{ID: id, TenantID: tenant, DeviceID: "d", DispatchAttempts: 1}
	if _, err := db.ExecContext(t.Context(), `INSERT INTO commands(id,tenant_id,device_id,status,next_dispatch_at,dispatch_attempts)
 VALUES ($1,$2,'d','created',now()+interval '1 hour',1)`, cmd.ID, tenant); err != nil {
		t.Fatal(err)
	}
	return cmd
}

func TestE2EBatchReplaySkipsPermanentRecords(t *testing.T) {
	if os.Getenv("IOT_E2E") == "" {
		t.Skip("requires Kafka and the release CLI")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	broker := runtimeconfig.SplitCSV(os.Getenv("KAFKA_BROKERS"))[0]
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
	client := &kafka.Client{Addr: kafka.TCP(broker)}
	defer client.DeleteTopics(ctx, &kafka.DeleteTopicsRequest{Topics: []string{topic, target}})
	for _, name := range []string{topic, target} {
		if err := kafkatest.WaitForTopic(ctx, client, name); err != nil {
			t.Fatal(err)
		}
	}
	writer := kafka.Writer{Addr: kafka.TCP(broker), Topic: topic, RequiredAcks: kafka.RequireAll, BatchSize: 1}
	defer writer.Close()
	const recoverable = `{"id":"replay","dispatchAttempts":1,"tenantId":"t","deviceId":"meter"}`
	for _, record := range []struct{ stage, value string }{
		{contracts.StageMQTTDecode, "{}"},
		{contracts.StageMQTTIdentity, "{}"},
		{contracts.StageCommandDecode, "not JSON"},
		{contracts.StageCommandDecode, `{"dispatchAttempts":-1}`},
		{contracts.StageCommandMQTT, recoverable},
		{contracts.StageCommandDecode, recoverable},
	} {
		body, err := json.Marshal(pipeline.DeadLetter{SourceTopic: target, Stage: record.stage, ValueBase64: base64.StdEncoding.EncodeToString([]byte(record.value))})
		if err != nil {
			t.Fatal(err)
		}
		if err = writer.WriteMessages(ctx, kafka.Message{Value: body}); err != nil {
			t.Fatal(err)
		}
	}
	run := func(stage, want string, args ...string) {
		t.Helper()
		limit := "1"
		if stage == contracts.StageCommandAck {
			limit = "4"
		}
		base := []string{"-stage", stage, "-brokers", broker, "-topic", topic, "-limit", limit, "-idle-timeout", "6s"}
		if len(args) == 0 {
			preview, err := exec.CommandContext(ctx, "dlq-replay", append(base, "-dry-run")...).CombinedOutput()
			token := regexp.MustCompile("confirm=([a-f0-9]{64}(?::[0-9]+)+)").FindSubmatch(preview)
			if err != nil || len(token) != 2 {
				t.Fatalf("preview %s: %v", preview, err)
			}
			if strings.Contains(want, "scanned=4 planned=0") {
				// Publish after preview. The fifth row must be left to the next run.
				if err := writer.WriteMessages(ctx, kafka.Message{Value: []byte(`{"stage":"command.ack"}`)}); err != nil {
					t.Fatal(err)
				}
			}
			if strings.Contains(want, "replayed=1") && stage == contracts.StageCommandDecode && !strings.Contains(string(preview), `tenantId="t" deviceId="meter" commandId="replay"`) {
				t.Fatalf("missing command identity: %s", preview)
			}
			args = []string{"-confirm", string(token[1])}
		}
		cmd := exec.CommandContext(ctx, "dlq-replay", append(base, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(out), want) {
			t.Fatalf("CLI output=%s err=%v want=%s", out, err, want)
		}
		if stage == contracts.StageCommandDecode && strings.Contains(want, "replayed=1") {
			// The committed offset has moved. Reusing a reviewed digest must
			// fail, even if the next scan would perform no actions.
			retry := exec.CommandContext(ctx, "dlq-replay", append(base, args...)...)
			out, err := retry.CombinedOutput()
			if err == nil || !strings.Contains(string(out), "DLQ plan changed") {
				t.Fatalf("stale preview output=%s err=%v", out, err)
			}
		}
	}
	run(contracts.StageCommandDecode, "planned=1 replayed=0 skipped=5 dryRun=true", "-dry-run")
	run(contracts.StageCommandDecode, "planned=1 replayed=1 skipped=5 dryRun=false")
	run(contracts.StageCommandDecode, "scanned=0 planned=0 replayed=0")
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
	store, err := pgstore.OpenPostgresStore(os.Getenv("POSTGRES_DSN"), time.Minute, false)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	tenant := topic
	if _, err = store.CreateTenantContext(ctx, device.Tenant{ID: tenant, Name: tenant}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.CreateDeviceContext(ctx, device.Device{TenantID: tenant, DeviceID: "d", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	rawMissing, err := json.Marshal(command.AckMessage{CommandID: "missing", TenantID: tenant, DeviceID: "d", Status: "acked"})
	if err != nil {
		t.Fatal(err)
	}
	missing, err := json.Marshal(pipeline.DeadLetter{SourceTopic: "tenant/" + tenant + "/device/d/ack", Stage: contracts.StageCommandAck, ValueBase64: base64.StdEncoding.EncodeToString(rawMissing)})
	if err != nil {
		t.Fatal(err)
	}
	if err = writer.WriteMessages(ctx, kafka.Message{Value: missing}); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", os.Getenv("POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var ids []string
	for i := range 3 {
		cmd := dispatchedFixture(t, db, tenant, fmt.Sprintf("%s-%d", tenant, i))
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
		raw, err := json.Marshal(command.AckMessage{CommandID: cmd.ID, TenantID: tenant, DeviceID: "d", Status: "acked"})
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(pipeline.DeadLetter{SourceTopic: "tenant/" + tenant + "/device/d/ack", Stage: contracts.StageCommandAck, ValueBase64: base64.StdEncoding.EncodeToString(raw)})
		if err != nil {
			t.Fatal(err)
		}
		if err = writer.WriteMessages(ctx, kafka.Message{Value: body}); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, cmd.ID)
	}
	run(contracts.StageCommandAck, "planned=4 replayed=1 skipped=9 dryRun=false")
	run(contracts.StageCommandAck, "scanned=0 planned=0 replayed=0")
	// A tail containing only other stages is inspectable repeatedly, then
	// skipped durably without changing those stages' independent offsets.
	run(contracts.StageCommandDecode, "scanned=4 planned=0 replayed=0 skipped=4", "-dry-run")
	run(contracts.StageCommandDecode, "scanned=4 planned=0 replayed=0 skipped=4")
	run(contracts.StageCommandDecode, "scanned=1 planned=0 replayed=0 skipped=1")
	run(contracts.StageCommandDecode, "scanned=0 planned=0 replayed=0")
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

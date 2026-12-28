package main

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/pgstore"
	"iot/internal/pipeline"
	"iot/internal/telemetry"
)

// TestReplayGroupIDIsPerStage pins the property that makes targeted replays safe.
// With one shared group, committing any matching record moves the group position
// past every earlier record, so a later run for a different stage would never see
// them; kafka-go only applies StartOffset when the group has no committed offset.
func TestReplayGroupIDIsPerStage(t *testing.T) {
	seen := map[string]string{}
	for _, stage := range contracts.DeadLetterStages() {
		group := replayGroupID(stage)
		if !strings.Contains(group, stage) {
			t.Fatalf("group %q should name its stage %q", group, stage)
		}
		if other, ok := seen[group]; ok {
			t.Fatalf("stages %q and %q share the group %q", other, stage, group)
		}
		seen[group] = stage
	}
}

func TestMQTTDeadLetterReplayTargetsKafkaTelemetry(t *testing.T) {
	item := pipeline.DeadLetter{ReceivedAt: time.Now().UTC().Format(time.RFC3339Nano), Stage: contracts.StageMQTTKafka, SourceTopic: "tenant/t/device/d/telemetry"}
	value := []byte(`{"msgId":"m","tenantId":"t","deviceId":"d","ts":1700000000000,"type":"telemetry","version":"v1","payload":{"x":1}}`)
	msg, err := pipeline.ReplayKafkaMessage(item, value, "iot.telemetry")
	topic, payload := msg.Topic, msg.Value
	if err != nil || topic != "iot.telemetry" || string(msg.Key) != "d" {
		t.Fatalf("topic=%s err=%v", topic, err)
	}
	var rec telemetry.Record
	if err := json.Unmarshal(payload, &rec); err != nil || rec.MsgID != "m" {
		t.Fatalf("converted record: %s err=%v", payload, err)
	}
	item.SourceTopic = "tenant/other/device/d/telemetry"
	if _, err := pipeline.ReplayKafkaMessage(item, value, "iot.telemetry"); err == nil {
		t.Fatal("foreign identity was replayed")
	}
}

func TestTelemetryReplayPreservesOriginalReceiveTime(t *testing.T) {
	received := time.Now().UTC().Add(-24 * time.Hour).Truncate(time.Microsecond)
	for _, stage := range []string{contracts.StageMQTTKafka, contracts.StageTelemetryDecode, contracts.StageTelemetryPostgres, contracts.StageTelemetryTDengine} {
		t.Run(stage, func(t *testing.T) {
			mqtt := stage == contracts.StageMQTTKafka
			item := pipeline.DeadLetter{Stage: stage, SourceTopic: "tenant/t/device/d/telemetry"}
			record := map[string]any{"msgId": "m", "tenantId": "t", "deviceId": "d", "ts": received.Add(-time.Hour).UnixMilli(), "type": "telemetry", "version": "v1", "payload": map[string]any{}}
			item.OccurredAt = received.Add(time.Hour).Format(time.RFC3339Nano)
			value, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := pipeline.ReplayKafkaMessage(item, value, "iot.telemetry"); err == nil {
				t.Fatal("missing server timestamp accepted")
			}
			if mqtt {
				item.ReceivedAt = received.Format(time.RFC3339Nano)
			} else {
				record["receivedAt"] = received
			}
			value, err = json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			msg, err := pipeline.ReplayKafkaMessage(item, value, "iot.telemetry")
			payload := msg.Value
			if err != nil {
				t.Fatal(err)
			}
			rec, err := telemetry.Decode(payload)
			if err != nil || !rec.ReceivedAt.Equal(received) {
				t.Fatalf("receivedAt=%v error=%v", rec.ReceivedAt, err)
			}
		})
	}
}

func replayAck(ctx context.Context, item pipeline.DeadLetter, value []byte, store command.ResultStore) error {
	item.ValueBase64 = base64.StdEncoding.EncodeToString(value)
	plan, err := planReplay(item)
	if err != nil {
		return err
	}
	return plan.applyAck(ctx, store)
}

type replayAckRecorder struct{ id, tenant, device string }

func (s *replayAckRecorder) AckCommandResultContext(_ context.Context, id, tenant, device string, _ contracts.CommandResult) (command.Record, error) {
	s.id, s.tenant, s.device = id, tenant, device
	return command.Record{}, nil
}

func TestAckReplayAppliesStateWithoutCommandPublish(t *testing.T) {
	store := &replayAckRecorder{}
	item := pipeline.DeadLetter{Stage: contracts.StageCommandAck, SourceTopic: "tenant/t/device/d/ack"}
	value := []byte(`{"status":"acked","commandId":"cmd","tenantId":"t","deviceId":"d"}`)
	if err := replayAck(context.Background(), item, value, store); err != nil {
		t.Fatal(err)
	}
	if store.id != "cmd" || store.tenant != "t" || store.device != "d" {
		t.Fatalf("wrong ACK: %+v", store)
	}
	item.SourceTopic = "tenant/other/device/d/ack"
	if err := replayAck(context.Background(), item, value, store); err == nil {
		t.Fatal("foreign ACK was replayed")
	}
}

func TestE2EAckReplayPostgres(t *testing.T) {
	if os.Getenv("IOT_E2E") == "" {
		t.Skip("set IOT_E2E=1")
	}
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://iot:iot123@localhost:5432/iot?sslmode=disable"
	}
	store, err := pgstore.OpenPostgresStore(dsn, 5*time.Minute, true)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	tenant := fmt.Sprintf("ack-replay-%d", time.Now().UnixNano())
	if _, err := store.CreateTenantContext(t.Context(), device.Tenant{ID: tenant, Name: tenant}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateDeviceContext(t.Context(), device.Device{TenantID: tenant, DeviceID: "d", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cmd := dispatchedFixture(t, db, tenant, tenant+"-cmd")
	cmd, err = store.AdmitCommandDelivery(t.Context(), cmd, 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.MarkCommandSentContext(t.Context(), cmd, 5*time.Minute); err != nil {
		t.Fatal(err)
	}
	item := pipeline.DeadLetter{Stage: contracts.StageCommandAck, SourceTopic: "tenant/" + tenant + "/device/d/ack"}
	value, _ := json.Marshal(command.AckMessage{Status: "failed", ErrorCode: "MOTOR_BLOCKED", Payload: json.RawMessage(`{"retry":false}`), CommandID: cmd.ID, TenantID: tenant, DeviceID: "d"})
	for i := 0; i < 2; i++ {
		if err := replayAck(context.Background(), item, value, store); err != nil {
			t.Fatal(err)
		}
	}
	got, err := store.GetCommandContext(t.Context(), cmd.ID)
	if err != nil || got.Status != contracts.CommandStatusFailed || got.Result == nil || got.Result.ErrorCode != "MOTOR_BLOCKED" {
		t.Fatalf("ACK replay did not persist failure: %+v", got)
	}
	var payload map[string]any
	if err := json.Unmarshal(got.Result.Payload, &payload); err != nil || payload["retry"] != false {
		t.Fatalf("ACK replay lost device payload: %s (err=%v)", got.Result.Payload, err)
	}
}

func TestPlanRejectsPermanentRecordsBeforeExecution(t *testing.T) {
	for _, stage := range []string{contracts.StageMQTTDecode, contracts.StageMQTTIdentity, "unrecognized", contracts.StageCommandAck} {
		if _, err := planReplay(pipeline.DeadLetter{Stage: stage, SourceTopic: "example", ValueBase64: "e30="}); err == nil {
			t.Errorf("invalid %s record scheduled for execution", stage)
		}
	}
}

func TestCommandDecodeReplayUsesWorkerDecoder(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload string
		replay  bool
	}{
		{"invalid JSON", "{", false},
		{"missing sequence", `{"id":"cmd-1","tenantId":"tenant","deviceId":"meter"}`, false},
		{"invalid attempt", `{"dispatchAttempts":-1}`, false},
		{"decodable command", `{"id":"cmd-1","tenantId":"tenant","deviceId":"meter","dispatchAttempts":1,"payload":{"extra":true}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			item := pipeline.DeadLetter{Stage: contracts.StageCommandDecode, SourceTopic: "iot.command", ValueBase64: base64.StdEncoding.EncodeToString([]byte(tc.payload))}
			plan, err := planReplay(item)
			if (err == nil) != tc.replay {
				t.Fatalf("plan=%+v err=%v", plan, err)
			}
			if !tc.replay {
				return
			}
			var notice map[string]any
			if err := json.Unmarshal(plan.message.Value, &notice); err != nil || plan.message.Topic != item.SourceTopic || len(notice) != 4 ||
				notice["id"] != "cmd-1" || notice["tenantId"] != "tenant" || notice["deviceId"] != "meter" || notice["dispatchAttempts"] != float64(1) {
				t.Fatalf("changed replay: %+v", plan)
			}
		})
	}
}

func TestReplayRequiresOneExplicitStage(t *testing.T) {
	for _, extra := range [][]string{nil, {"-confirm", "digest"}, {"-confirm", strings.Repeat("a", 64), "-dry-run"}} {
		if _, err := parseOptions(append([]string{"-stage", "command.ack"}, extra...)); err == nil {
			t.Errorf("accepted ambiguous execution mode %q", extra)
		}
	}
	for _, args := range [][]string{
		nil,
		{"-stage", "command.ack", "-stage", "command.decode"},
		{"-stage", "typo"},
		{"-stage", "telemetry.postgres", "-limit", "0"},
		{"-stage", "telemetry.postgres", "-scan-limit", "0"},
		{"-stage", "command.ack", "-idle-timeout", "-1s"},
		{"-stage", "command.ack", "-group", "other"},
		{"-stage", "command.ack", "extra"},
		{"-stage", "command.ack", "-brokers", ","},
	} {
		if _, err := parseOptions(append(args, "-dry-run")); err == nil {
			t.Errorf("accepted %q", args)
		}
	}
	if o, err := parseOptions([]string{"-stage", "command.ack", "-dry-run"}); err != nil || !o.dryRun || o.stage != "command.ack" {
		t.Fatalf("%+v %v", o, err)
	}
}

package console

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/contracts"
	"iot/internal/pipeline"
)

func TestDeadLetterVisibilityAndScope(t *testing.T) {
	b := letterBroker{topic: "dlq", telemetry: "telemetry", commands: "commands"}
	at := time.Now().UTC()
	item := pipeline.DeadLetter{SourceTopic: b.telemetry, Key: "sensitive-key", Stage: contracts.StageTelemetryDecode, OccurredAt: at.Format(time.RFC3339Nano), Error: "unexpected end of JSON input: private-source", ValueBase64: base64.StdEncoding.EncodeToString([]byte("private-data"))}
	scope := alertScope{Service: "device-worker", Stage: item.Stage, At: at}
	describe := func() (recoveryRecord, bool) {
		raw, _ := json.Marshal(item)
		return b.describe("cluster", kafka.Message{Value: raw, Time: at}, scope, "alpha")
	}
	rec, ok := describe()
	if !ok || rec.Replayable || rec.Device != "" {
		t.Fatal("unattributable message should have metadata only")
	}
	public, _ := json.Marshal(rec.letterView)
	if strings.Contains(string(public), "private") || strings.Contains(string(public), "sensitive") {
		t.Fatal("sensitive metadata")
	}
	scope.At = at.Add(6 * time.Minute)
	if _, ok = describe(); ok {
		t.Fatal("outside alert window")
	}
	scope.At = at.Add(7 * time.Minute)
	raw, _ := json.Marshal(item)
	late, ok := b.describe("cluster", kafka.Message{Value: raw, Time: scope.At}, scope, "alpha")
	if !ok || !late.At.Equal(at) || !late.WrittenAt.Equal(scope.At) {
		t.Fatalf("delayed DLQ record: %+v", late)
	}
	scope.At = at
	scope.Service = "telemetry-ingestor"
	if _, ok = describe(); ok {
		t.Fatal("wrong service")
	}
	scope.Service = "device-worker"
	scope.Stage = contracts.StageCommandMQTT
	if _, ok = describe(); ok {
		t.Fatal("wrong stage")
	}
	scope.Stage = item.Stage
	item.ValueBase64 = base64.StdEncoding.EncodeToString([]byte(`{"tenantId":"other","deviceId":"meter"}`))
	if _, ok = describe(); ok {
		t.Fatal("other tenant")
	}
	item.Key = "meter"
	item.ValueBase64 = base64.StdEncoding.EncodeToString([]byte(`{"tenantId":"alpha","deviceId":"meter","msgId":"old","ts":1,"type":"sample","version":"1","payload":{},"receivedAt":"2026-01-01T00:00:00Z"}`))
	if recovered, visible := describe(); !visible || recovered.Replayable {
		t.Fatal("invalid timestamp must prevent replay")
	}
	item.ValueBase64 = base64.StdEncoding.EncodeToString([]byte(`{"tenantId":"alpha","deviceId":"meter","msgId":"old","ts":1767225600000,"type":"sample","version":"1","payload":{},"receivedAt":"2026-01-01T00:00:00Z"}`))
	if recovered, visible := describe(); !visible || !recovered.Replayable || recovered.key != item.Key {
		t.Fatal("valid historical Kafka telemetry must be replayable")
	}
	item.Stage, scope.Stage, item.Error = contracts.StageTelemetryTDengine, contracts.StageTelemetryTDengine, "timestamp_range"
	if recovered, visible := describe(); !visible || recovered.Replayable || recovered.Reason != item.Error {
		t.Fatal("quarantine is diagnostic only")
	}
	item.Error = "connection refused"
	if recovered, visible := describe(); !visible || !recovered.Replayable {
		t.Fatal("transient TDengine failure must remain replayable")
	}
	item.Key = "other-device"
	if recovered, visible := describe(); !visible || recovered.Replayable {
		t.Fatal("mismatched source key must not authorize replay")
	}
	item.Stage = contracts.StageCommandAck
	scope.Stage = item.Stage
	item.SourceTopic = "tenant/alpha/device/meter/ack"
	item.ValueBase64 = base64.StdEncoding.EncodeToString([]byte(`{"tenantId":"other","deviceId":"meter","commandId":"c","status":"acked"}`))
	rec, ok = describe()
	if !ok || rec.Replayable {
		t.Fatal("mismatched ACK identity")
	}
}

func TestAdmittedCommandLettersAreDiagnostic(t *testing.T) {
	b := letterBroker{topic: "dlq", telemetry: "telemetry", commands: "commands"}
	now := time.Now().UTC()
	for _, stage := range []string{contracts.StageCommandMQTT, contracts.StageCommandTopic, contracts.StageCommandEncode, contracts.StageCommandDecode} {
		item := pipeline.DeadLetter{Stage: stage, OccurredAt: now.Format(time.RFC3339Nano), SourceTopic: b.commands, Key: "d", ValueBase64: base64.StdEncoding.EncodeToString([]byte(`{"tenantId":"t","deviceId":"d","id":"cmd","dispatchAttempts":1}`))}
		raw, _ := json.Marshal(item)
		rec, ok := b.describe("cluster", kafka.Message{Time: now, Value: raw}, alertScope{Service: "device-worker", At: now}, "t")
		if !ok || rec.Replayable != (stage == contracts.StageCommandDecode) || (!rec.Replayable && !strings.Contains(rec.Impact, "仅供诊断")) {
			t.Fatalf("%s: %+v", stage, rec)
		}
	}
}

func TestTDengineBacklogDeadLetterScope(t *testing.T) {
	scope := alertScope{Service: "iot-core", Rule: "iot-tdengine-backlog", At: time.Now().UTC()}
	b := letterBroker{telemetry: "iot.telemetry"}
	for _, tc := range []struct {
		stage, tenant string
		visible       bool
	}{
		{contracts.StageTelemetryTDengine, "alpha", true},
		{contracts.StageTelemetryTDengine, "other", false},
		{contracts.StageTelemetryDecode, "alpha", false},
	} {
		value, _ := json.Marshal(contracts.Envelope{TenantID: tc.tenant, DeviceID: "meter", Payload: json.RawMessage(`{}`)})
		raw, _ := json.Marshal(pipeline.DeadLetter{SourceTopic: b.telemetry, Key: "meter", Stage: tc.stage, OccurredAt: scope.At.Format(time.RFC3339Nano), ValueBase64: base64.StdEncoding.EncodeToString(value)})
		if _, ok := b.describe("cluster", kafka.Message{Value: raw, Time: scope.At}, scope, "alpha"); ok != tc.visible {
			t.Errorf("stage=%s tenant=%s visible=%t", tc.stage, tc.tenant, ok)
		}
	}
}

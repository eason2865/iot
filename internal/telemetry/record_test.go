package telemetry

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"iot/internal/contracts"
)

func TestRestoreTimestampAgainstOriginalReceipt(t *testing.T) {
	at := time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)
	rec := Record{TenantID: "t", DeviceID: "d", MsgID: "x", Type: "sample", Version: "v1", ReceivedAt: at, Payload: []byte("{}")}
	for _, ts := range []int64{1, at.Unix(), at.UnixMicro(), at.Add(5*time.Minute).UnixMilli() + 1} {
		rec.Ts = ts
		raw, _ := json.Marshal(rec)
		if _, err := Decode(raw); !errors.Is(err, contracts.ErrEnvelopeTimestampOutOfRange) {
			t.Errorf("ts=%d: %v", ts, err)
		}
	}
	rec.Ts = at.Add(5 * time.Minute).UnixMilli()
	raw, _ := json.Marshal(rec)
	if _, err := Decode(raw); err != nil {
		t.Fatal(err)
	}
}

func TestScanRevisitsExpiredLeasesWithoutLosingForwardProgress(t *testing.T) {
	var cursor ScanCursor
	now := time.Now()
	for i := range maxForwardPages {
		if after, probe := cursor.Start(now); after != int64(i) || probe {
			t.Fatal(after, probe)
		}
		cursor.Finish(now, false, int64(i+1), false)
	}
	if after, probe := cursor.Start(now); after != 0 || !probe {
		t.Fatal(after, probe)
	}
	cursor.Finish(now, true, 1, false)
	if after, probe := cursor.Start(now); after != maxForwardPages || probe {
		t.Fatal(after, probe)
	}
	now = now.Add(headInterval)
	if after, probe := cursor.Start(now); after != 0 || !probe {
		t.Fatal(after, probe)
	}
	if !cursor.Finish(now, true, 0, true) {
		t.Fatal("empty probe paused forward progress")
	}
	if cursor.Finish(now, false, 0, true) {
		t.Fatal("empty forward scan should idle")
	}
}

func TestLiveStateRequiresCurrentActivation(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		version        int64
		backfill, want bool
	}{
		{0, false, false}, {1, true, false}, {1, false, true}, {2, false, false},
	} {
		rec := Record{TenantID: "t", DeviceID: "d", MsgID: "m", Type: "telemetry", Version: "v1", Payload: json.RawMessage(`{}`), Ts: now.UnixMilli(), ReceivedAt: now.Add(45 * time.Second), Backfill: tc.backfill, ActivationVersion: tc.version}
		data, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(data)
		if err != nil || got.ActivationVersion != tc.version || got.AppliesToLiveState(1) != tc.want {
			t.Errorf("case %+v: %+v %v", tc, got, err)
		}
	}
}

func TestLiveAndRecoveredTelemetryRejectAmbiguousFlags(t *testing.T) {
	for _, field := range []string{`"backfill":null,`, `"backfill":true,"backfill":false,`, `"backfill":"false",`, `"Backfill":true,`, `"backfill":1,`, `"backfill":false,`, `"backfill":true,`, ""} {
		base := field + `"msgId":"m","deviceId":"d","tenantId":"t","ts":1700000000000,"type":"telemetry","version":"v1","payload":{"nullable":null}`
		env, err := contracts.DecodeEnvelope([]byte("{" + base + "}"))
		rec, recoveryErr := Decode([]byte(`{"receivedAt":"2024-01-01T00:00:00Z",` + base + "}"))
		valid := field == "" || field == `"backfill":false,` || field == `"backfill":true,`
		if (err == nil) != valid || (recoveryErr == nil) != valid || valid && (env.Backfill != rec.Backfill || env.Backfill != (field == `"backfill":true,`)) {
			t.Fatalf("%q: %v %v", field, err, recoveryErr)
		}
	}
}

func TestTelemetryIDsPreserveUnicodeIdentity(t *testing.T) {
	for _, tc := range []struct{ encoded, want string }{
		{`\ud800`, ""}, {`\ud801`, ""}, {`\udfff`, ""}, {`\ud800\ud800`, ""},
		{`\ufffd`, "�"}, {`\ud83d\ude80`, "🚀"}, {`\\ud800`, `\ud800`},
	} {
		fields := `"msgId":"` + tc.encoded + `","deviceId":"d","tenantId":"t","ts":1700000000000,"type":"telemetry","version":"v1","payload":{}`
		env, e := contracts.DecodeEnvelope([]byte("{" + fields + "}"))
		rec, r := Decode([]byte(`{"receivedAt":"2024-01-01T00:00:00Z",` + fields + "}"))
		if (tc.want == "") != (e != nil) || (tc.want == "") != (r != nil) || env.MsgID != tc.want || rec.MsgID != tc.want {
			t.Errorf("%s: envelope=%q %v record=%q %v", tc.encoded, env.MsgID, e, rec.MsgID, r)
		}
	}
}

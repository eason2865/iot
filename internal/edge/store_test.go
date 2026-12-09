package edge

import (
	"testing"
	"time"

	"iot/internal/contracts"
)

func TestStateBelongsToOneInstallation(t *testing.T) {
	dir := t.TempDir()
	binding := []string{"gateway-a", "broker", "instrument", "tenant", "meter"}
	open := func(binding []string) *Store {
		t.Helper()
		s, err := Open(dir, binding, 10)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open(binding)
	env := contracts.Envelope{MsgID: "m", TenantID: "tenant", DeviceID: "meter", Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: []byte(`{"value":5}`)}
	if _, err := s.Enqueue(env); err != nil {
		t.Fatal(err)
	}
	if err := s.SetProfile(&contracts.AccessProfile{ProductID: "meter", Protocol: contracts.ProtocolMQTT}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for i := range binding {
		other := append([]string(nil), binding...)
		other[i] = "different"
		s := open(other)
		if batch, _, err := s.RecoveryBatches(1, 0); len(batch) != 0 || err != nil {
			t.Fatalf("binding %d shared telemetry: %v", i, err)
		}
		if _, err := s.Profile(); err == nil {
			t.Fatalf("binding %d shared credentials scope", i)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	original := open(binding)
	defer original.Close()
	batch, _, err := original.RecoveryBatches(1, 0)
	if err != nil || len(batch) != 1 || batch[0].Envelope.MsgID != env.MsgID || batch[0].Envelope.Ts != env.Ts {
		t.Fatalf("original queue: %+v %v", batch, err)
	}
}

func TestScanWrapsAfterDeletedCursorAndSkipsLiveSample(t *testing.T) {
	s, err := Open(t.TempDir(), []string{"scan"}, 6)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var live Sample
	for _, id := range []string{"a", "b", "c", "live"} {
		live, err = s.Enqueue(contracts.Envelope{MsgID: id})
		if err != nil {
			t.Fatal(err)
		}
	}
	scan := func(want string) []Sample {
		t.Helper()
		rows, _, err := s.RecoveryBatches(2, live.Key)
		if err != nil {
			t.Fatal(err)
		}
		var got string
		for _, s := range rows {
			got += s.Envelope.MsgID
		}
		if got != want {
			t.Fatalf("got %q want %q", got, want)
		}
		if err := s.MarkReplayAttempt(rows[len(rows)-1].Key); err != nil {
			t.Fatal(err)
		}
		return rows
	}
	first := scan("ab")
	if err := s.Ack(first[1:]); err != nil {
		t.Fatal(err)
	}
	scan("c")
	scan("ac")
}

func TestRecoveryBatchesShareBudgetAcrossDisjointCursors(t *testing.T) {
	s, err := Open(t.TempDir(), []string{"split"}, 10)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := 0; i < 10; i++ {
		if _, err := s.Enqueue(contracts.Envelope{}); err != nil {
			t.Fatal(err)
		}
	}
	// The receipt scan advances past 1–4, but MQTT has not attempted any row.
	if _, _, err := s.RecoveryBatches(4, 0); err != nil {
		t.Fatal(err)
	}
	checks, replay, err := s.RecoveryBatches(4, 0)
	if err != nil || len(checks) != 4 || len(replay) != 2 {
		t.Fatalf("checks=%v replay=%v err=%v", checks, replay, err)
	}
	for i, want := range []uint64{5, 6, 1, 2} {
		if checks[i].Key != want {
			t.Fatalf("receipt keys: %v", checks)
		}
	}
	if replay[0].Key != 1 || replay[1].Key != 2 {
		t.Fatalf("replay: %v", replay)
	}
	if err := s.MarkReplayAttempt(1); err != nil {
		t.Fatal(err)
	}
	checks, replay, err = s.RecoveryBatches(4, 0)
	if err != nil || len(checks) != 4 || checks[0].Key != 7 || len(replay) == 0 || replay[0].Key != 2 {
		t.Fatalf("checks=%v replay=%v err=%v", checks, replay, err)
	}
}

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
		if batch, err := s.Oldest(1); len(batch) != 0 || err != nil {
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
	batch, err := original.Oldest(1)
	if err != nil || len(batch) != 1 || batch[0].Envelope.MsgID != env.MsgID || batch[0].Envelope.Ts != env.Ts {
		t.Fatalf("original queue: %+v %v", batch, err)
	}
}

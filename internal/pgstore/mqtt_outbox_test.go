package pgstore

import (
	"bytes"
	"testing"

	"iot/internal/contracts"
)

func TestOnlyCurrentOutboxLeaseCanComplete(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	data := []byte("original failure")
	if err := s.EnqueueMQTTDeadLetter(ctx, "events", "mqtt.decode", data); err != nil {
		t.Fatal(err)
	}
	first, err := s.ClaimMQTTDeadLetter(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.ClaimMQTTDeadLetter(ctx); !contracts.IsNotFound(err) {
		t.Fatalf("leased item was available: %v", err)
	}
	if _, err = s.db.Exec("UPDATE mqtt_dead_letter_outbox SET available_at=now() WHERE id=$1", first.ID); err != nil {
		t.Fatal(err)
	}
	second, err := s.ClaimMQTTDeadLetter(ctx)
	if err != nil || first.ID != second.ID || second.LeaseUntil.Equal(first.LeaseUntil) || string(second.Key) != "events" || second.Stage != "mqtt.decode" || !bytes.Equal(second.Body, data) {
		t.Fatal(second, err)
	}
	if err = s.CompleteMQTTDeadLetter(ctx, first); err != nil {
		t.Fatal(err)
	}
	var count int
	if err = s.db.QueryRow("SELECT count(*) FROM mqtt_dead_letter_outbox").Scan(&count); err != nil || count != 1 {
		t.Fatalf("stale lease deleted a reclaimed message: %d %v", count, err)
	}
	if err = s.CompleteMQTTDeadLetter(ctx, second); err != nil {
		t.Fatal(err)
	}
	if err = s.db.QueryRow("SELECT count(*) FROM mqtt_dead_letter_outbox").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}

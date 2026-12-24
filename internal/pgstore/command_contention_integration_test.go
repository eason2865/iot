package pgstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"iot/internal/device"
)

func TestLockedDeviceDoesNotStarveCommandPool(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	if _, err := s.CreateDeviceContext(ctx, device.Device{TenantID: "t", DeviceID: "other", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	s.db.SetMaxOpenConns(2)
	lock, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err = lock.Exec("SELECT 1 FROM devices WHERE device_id='d' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	waiting, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := s.CreateCommandWithKey(waiting, "t", "d", "blocked", nil)
		done <- err
	}()
	// Wait until the other pool connection has been used by the blocked request.
	deadline := time.Now().Add(time.Second)
	for s.db.Stats().OpenConnections < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if s.db.Stats().OpenConnections < 2 {
		t.Fatal("command did not start")
	}
	fast, stop := context.WithTimeout(ctx, 800*time.Millisecond)
	defer stop()
	if _, err := s.CreateCommandWithKey(fast, "t", "other", "unrelated", nil); err != nil {
		t.Errorf("unrelated command: %v", err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Errorf("interrupted command: %v", err)
	}
	if err = lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	var count int
	if err = s.db.QueryRow("SELECT count(*) FROM commands WHERE device_id='d'").Scan(&count); err != nil || count != 0 {
		t.Fatalf("late commands=%d error=%v", count, err)
	}
}

package pgstore

import (
	"slices"
	"sync"
	"testing"
	"time"

	"iot/internal/command"
	commandapp "iot/internal/command/application"
)

func TestDispatchBeyondBlockedWindow(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	// Identical timestamps force the ID tie-break. The deferred head of d
	// blocks its entire queue, including followers beyond the first window.
	_, err := s.db.ExecContext(ctx, `INSERT INTO commands(id,tenant_id,device_id,status,created_at,next_dispatch_at,expires_at)
SELECT lpad(i::text,3,'0'),'t',
 CASE WHEN i=1 THEN 'x' WHEN i>=65 THEN 'y' ELSE 'd' END,
 'created',now(),CASE WHEN i=0 THEN now()+interval '1 hour' ELSE now() END,
 now()+interval '2 hours' FROM generate_series(0,66) i`)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.ClaimCommandsForDispatchContext(ctx, 3, time.Minute)
	if err != nil || len(rows) != 2 {
		t.Fatalf("claim=%v err=%v", rows, err)
	}
	ids := []string{rows[0].ID, rows[1].ID}
	slices.Sort(ids)
	if !slices.Equal(ids, []string{"001", "065"}) {
		t.Fatalf("unexpected heads: %v", ids)
	}
	if rows, err := s.ClaimCommandsForDispatchContext(ctx, 1, time.Minute); err != nil || len(rows) != 0 {
		t.Fatalf("bypassed active lease or backoff: %v err=%v", rows, err)
	}
}

func TestDispatchSkipsLockedWindowWithoutOvertaking(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	_, err := s.db.ExecContext(ctx, `INSERT INTO commands(id,tenant_id,device_id,status,created_at,next_dispatch_at,expires_at)
SELECT lpad(i::text,3,'0'),'t',CASE WHEN i=65 THEN '1' ELSE i::text END,
 'created',now(),now(),now()+interval '1 hour' FROM generate_series(1,66) i`)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT id FROM commands WHERE id<='064' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	rows, err := s.ClaimCommandsForDispatchContext(ctx, 1, time.Minute)
	if err != nil || len(rows) != 1 || rows[0].ID != "066" {
		t.Fatalf("expected only device 66 while earlier heads are locked: %v err=%v", rows, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	rows, err = s.ClaimCommandsForDispatchContext(ctx, 64, time.Minute)
	if err != nil || len(rows) != 64 {
		t.Fatalf("claimed %d heads after unlock, err=%v", len(rows), err)
	}
}

func TestConcurrentDispatchClaimsDistinctDeviceHeads(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	const perLane = 12
	_, err := s.db.ExecContext(ctx, `INSERT INTO commands(id,tenant_id,device_id,status,created_at,next_dispatch_at,expires_at)
SELECT i::text||'-'||n,'t',i::text,'created',now(),now(),now()+interval '1 hour'
FROM generate_series(1,$1::int) i CROSS JOIN generate_series(1,2) n`, commandapp.DefaultConcurrency*perLane)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	var claims [commandapp.DefaultConcurrency][]command.Record
	for lane := range claims {
		wg.Go(func() {
			<-start
			rows, err := s.ClaimCommandsForDispatchContext(ctx, perLane, time.Minute)
			if err != nil || len(rows) != perLane {
				t.Errorf("lane %d: got %d heads, err=%v", lane, len(rows), err)
			}
			claims[lane] = rows
		})
	}
	close(start)
	wg.Wait()
	seen := make(map[string]bool)
	for _, rows := range claims {
		for _, cmd := range rows {
			if cmd.ID != cmd.DeviceID+"-1" || seen[cmd.DeviceID] {
				t.Fatalf("duplicate claim or overtaking: %s", cmd.ID)
			}
			seen[cmd.DeviceID] = true
		}
	}
}

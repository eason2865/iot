package ota

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"iot/internal/ota/domain"
	otapg "iot/internal/ota/postgres"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestActivateAndDrainNotifications(t *testing.T) {
	dsn := os.Getenv("IOT_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOT_POSTGRES_TEST_DSN")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Session-local tables isolate the scheduler from the rest of the application.
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	check(err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `CREATE TEMP TABLE ota_rollouts AS SELECT 't'::text tenant,'j'::text id,1 timeout_minutes,'running'::text status;
 CREATE TEMP TABLE ota_targets AS SELECT 't'::text tenant,'j'::text job, n::text device,1 batch,'queued'::text status,
 NULL::timestamptz notify_after,NULL::timestamptz deadline FROM generate_series(1,500) n`)
	check(err)
	var before time.Time
	check(tx.QueryRowContext(ctx, "SELECT statement_timestamp()").Scan(&before))
	check(otapg.Activate(ctx, tx, "t", "j", 1))
	check(tx.Commit())
	var sameWindow bool
	check(db.QueryRowContext(ctx, "SELECT min(notify_after)>=$1 AND count(distinct deadline)=1 AND min(deadline-notify_after)=interval '1 minute' FROM ota_targets", before).Scan(&sameWindow))
	if !sameWindow {
		t.Fatal("batch did not start at activation")
	}
	var calls, running, peak atomic.Int32
	gate := make(chan struct{})
	var failed atomic.Bool
	s := Service{store: otapg.New(db), notify: func(ctx context.Context, nty domain.Notification) error {
		n := running.Add(1)
		defer running.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		if calls.Add(1) == notificationConcurrency {
			close(gate)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-gate:
		}
		if nty.Device == "1" && !failed.Swap(true) {
			return errors.New("transient failure")
		}
		return nil
	}}
	for {
		more, err := s.notifyBatch(ctx)
		check(err)
		if !more {
			break
		}
	}
	if calls.Load() != 500 || peak.Load() != notificationConcurrency {
		t.Fatal(calls.Load(), peak.Load())
	}
	var queue string
	var count int
	var age float64
	check(db.QueryRowContext(ctx, otapg.NotificationBacklogSQL).Scan(&queue, &count, &age))
	if count != 1 || queue != "ota_notify" || age < 0 {
		t.Fatal(queue, count, age)
	}
	_, err = db.ExecContext(ctx, "UPDATE ota_targets SET notify_after=now() WHERE device='1'")
	check(err)
	_, err = s.notifyBatch(ctx)
	check(err)
	check(db.QueryRowContext(ctx, otapg.NotificationBacklogSQL).Scan(&queue, &count, &age))
	if count != 0 || calls.Load() != 501 {
		t.Fatal(count, calls.Load())
	}
}

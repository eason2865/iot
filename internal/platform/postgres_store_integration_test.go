package platform

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"

	"iot/internal/command"
	"iot/internal/contracts"
)

// Every test owns a schema; the application database and running workers are untouched.
func isolatedPostgresStore(t testing.TB) *PostgresStore {
	t.Helper()
	dsn := os.Getenv("IOT_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("set IOT_POSTGRES_TEST_DSN to run PostgreSQL regressions")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin := stdlib.OpenDB(*cfg)
	schema := fmt.Sprintf("regression_%d", time.Now().UnixNano())
	if _, err = admin.Exec("CREATE SCHEMA " + schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec("DROP SCHEMA " + schema + " CASCADE"); _ = admin.Close() })
	cfg.RuntimeParams["search_path"] = schema
	db := stdlib.OpenDB(*cfg)
	s := &PostgresStore{db: db, ttl: 5 * time.Minute, ackTimeout: 5 * time.Minute}
	t.Cleanup(func() { _ = db.Close() })
	if err = s.MigrateSchema(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err = s.CreateTenantContext(t.Context(), Tenant{ID: "t", Name: "test"}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.CreateDeviceContext(t.Context(), Device{TenantID: "t", DeviceID: "d", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestFinalDispatchAttemptKeepsActiveLease(t *testing.T) {
	s := isolatedPostgresStore(t)
	cmd, err := s.CreateCommandWithKey(t.Context(), "t", "d", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec(`UPDATE commands SET dispatch_attempts=9, next_dispatch_at=NOW()-INTERVAL '1 second' WHERE id=$1`, cmd.ID); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimCommandsForDispatchContext(t.Context(), 1, time.Minute)
	if err != nil || len(claimed) != 1 || claimed[0].DispatchAttempts != 10 {
		t.Fatalf("claim=%v err=%v", claimed, err)
	}
	_, failed, err := s.RecoverStaleCommandsContext(t.Context(), time.Minute, 10)
	if err != nil || failed != 0 {
		t.Fatalf("active last attempt failed: count=%d err=%v", failed, err)
	}
	if _, err = s.db.Exec(`UPDATE commands SET dispatch_lease_until=NOW()-INTERVAL '1 second' WHERE id=$1`, cmd.ID); err != nil {
		t.Fatal(err)
	}
	claimed, err = s.ClaimCommandsForDispatchContext(t.Context(), 1, time.Minute)
	if err != nil || len(claimed) != 0 {
		t.Fatalf("exhausted attempt reclaimed: %v %v", claimed, err)
	}
	_, failed, err = s.RecoverStaleCommandsContext(t.Context(), time.Minute, 10)
	if err != nil || failed != 1 {
		t.Fatalf("expired final lease not failed: %d %v", failed, err)
	}
}

func TestFinalDispatchLeaseBlocksNextCommandUntilReleased(t *testing.T) {
	for _, outcome := range []string{"published", "lease elapsed"} {
		t.Run(outcome, func(t *testing.T) {
			s, ctx := isolatedPostgresStore(t), t.Context()
			first, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.db.Exec(`UPDATE commands SET dispatch_attempts=$1 WHERE id=$2`, command.MaxDispatchAttempts-1, first.ID); err != nil {
				t.Fatal(err)
			}
			claimed, err := s.ClaimCommandsForDispatchContext(ctx, 1, time.Minute)
			if err != nil || len(claimed) != 1 || claimed[0].DispatchAttempts != command.MaxDispatchAttempts {
				t.Fatalf("final claim=%v err=%v", claimed, err)
			}
			second, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
			if err != nil {
				t.Fatal(err)
			}
			if rows, err := s.ClaimCommandsForDispatchContext(ctx, 2, time.Minute); err != nil || len(rows) != 0 {
				t.Fatalf("overtook active final publication: %v err=%v", rows, err)
			}
			if outcome == "published" {
				err = s.MarkCommandPublishedContext(ctx, first.ID, command.MaxDispatchAttempts)
			} else {
				_, err = s.db.Exec(`UPDATE commands SET dispatch_lease_until=statement_timestamp() WHERE id=$1`, first.ID)
			}
			if err != nil {
				t.Fatal(err)
			}
			if rows, err := s.ClaimCommandsForDispatchContext(ctx, 2, time.Minute); err != nil || len(rows) != 1 || rows[0].ID != second.ID {
				t.Fatalf("expected second command only after %s: %v err=%v", outcome, rows, err)
			}
		})
	}
}

func TestStaleDispatcherCannotOverwriteNewLease(t *testing.T) {
	s := isolatedPostgresStore(t)
	cmd, err := s.CreateCommandWithKey(t.Context(), "t", "d", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec(`UPDATE commands SET dispatch_attempts=2,dispatch_lease_until=NOW()+INTERVAL '1 minute' WHERE id=$1`, cmd.ID); err != nil {
		t.Fatal(err)
	}
	if err = s.MarkCommandPublishedContext(t.Context(), cmd.ID, 1); err != nil {
		t.Fatal(err)
	}
	if err = s.RescheduleCommandContext(t.Context(), cmd.ID, 1, time.Hour); err != nil {
		t.Fatal(err)
	}
	var untouched bool
	if err = s.db.QueryRow(`SELECT status='created' AND dispatch_lease_until < NOW()+INTERVAL '2 minutes' AND NOT EXISTS(SELECT 1 FROM command_events WHERE command_id=$1 AND event_type='published') FROM commands WHERE id=$1`, cmd.ID).Scan(&untouched); err != nil || !untouched {
		t.Fatalf("stale dispatcher changed current claim: %v %v", untouched, err)
	}
	if err = s.MarkCommandPublishedContext(t.Context(), cmd.ID, 2); err != nil {
		t.Fatal(err)
	}
	stored, err := s.GetCommandContext(t.Context(), cmd.ID)
	if err != nil || stored.Status != contracts.CommandStatusPublished {
		t.Fatalf("current claim not published: %+v", stored)
	}
}

func TestCommandTransitionAuditAtomicity(t *testing.T) {
	for _, event := range []string{"published", "delivered", "timeout", "requeued", "failed"} {
		t.Run(event, func(t *testing.T) {
			s := isolatedPostgresStore(t)
			cmd, err := s.CreateCommandWithKey(t.Context(), "t", "d", "", nil)
			if err != nil {
				t.Fatal(err)
			}
			prior, want := "created", event
			switch event {
			case "delivered":
				want = "sent"
			case "timeout":
				prior = "sent"
			case "requeued":
				prior = "published"
				want = "created"
			}
			if _, err = s.db.Exec(`UPDATE commands SET status=$2, dispatch_attempts=10, next_dispatch_at=NOW()-INTERVAL '1 minute', updated_at=NOW()-INTERVAL '1 hour', deadline_at=NOW()-INTERVAL '1 minute' WHERE id=$1`, cmd.ID, prior); err != nil {
				t.Fatal(err)
			}
			if event == "delivered" {
				cmd.DispatchAttempts = 10
				cmd, err = s.AdmitCommandDelivery(t.Context(), cmd, commandDeliveryLease)
				if err != nil {
					t.Fatal(err)
				}
			}
			if event == "requeued" {
				if _, err = s.db.Exec(`UPDATE commands SET dispatch_attempts=9 WHERE id=$1`, cmd.ID); err != nil {
					t.Fatal(err)
				}
			}
			// Force the audit insert to fail after the state update has run.
			if _, err = s.db.Exec(`ALTER TABLE command_events ADD CONSTRAINT reject_event CHECK(event_type <> '` + event + `')`); err != nil {
				t.Fatal(err)
			}
			if event == "published" {
				if _, err = s.db.Exec(`UPDATE commands SET dispatch_lease_until=NOW()+INTERVAL '1 hour' WHERE id=$1`, cmd.ID); err != nil {
					t.Fatal(err)
				}
			}
			transition := func() error {
				switch event {
				case "published":
					return s.MarkCommandPublishedContext(t.Context(), cmd.ID, 10)
				case "delivered":
					return s.MarkCommandSentContext(t.Context(), cmd, time.Minute)
				case "timeout":
					_, err = s.ExpireCommandsContext(t.Context())
				case "requeued", "failed":
					_, _, err = s.RecoverStaleCommandsContext(t.Context(), time.Minute, 10)
				}
				return err
			}
			if err = transition(); err == nil {
				t.Fatal("expected audit failure")
			}
			var status string
			if err = s.db.QueryRow(`SELECT status FROM commands WHERE id=$1`, cmd.ID).Scan(&status); err != nil {
				t.Fatal(err)
			}
			if status != prior {
				t.Fatalf("state committed without audit: got %s want %s", status, prior)
			}
			if _, err = s.db.Exec(`ALTER TABLE command_events DROP CONSTRAINT reject_event`); err != nil {
				t.Fatal(err)
			}
			s.db.SetMaxOpenConns(1)
			done := make(chan error, 1)
			go func() { done <- transition() }()
			select {
			case err = <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				s.db.SetMaxOpenConns(2)
				<-done
				t.Fatal("transition needs a second pool connection")
			}
			if err = s.db.QueryRow(`SELECT status FROM commands WHERE id=$1`, cmd.ID).Scan(&status); err != nil || status != want {
				t.Fatalf("status=%s want=%s err=%v", status, want, err)
			}
			if err = transition(); err != nil {
				t.Fatal(err)
			}
			var count int
			if err = s.db.QueryRow(`SELECT COUNT(*) FROM command_events WHERE command_id=$1 AND event_type=$2`, cmd.ID, event).Scan(&count); err != nil || count != 1 {
				t.Fatalf("audit count=%d err=%v", count, err)
			}
		})
	}
}

func TestPostgresWritesWithOneConnection(t *testing.T) {
	for _, op := range []string{"telemetry", "command", "duplicate"} {
		t.Run(op, func(t *testing.T) {
			s := isolatedPostgresStore(t)
			env := contracts.Envelope{MsgID: "m", TenantID: "t", DeviceID: "d", Ts: time.Now().UnixMilli(), Type: "telemetry", Version: "v1", Payload: []byte(`{}`)}
			if op == "duplicate" {
				if _, err := s.RecordTelemetryContext(t.Context(), env); err != nil {
					t.Fatal(err)
				}
			}
			s.db.SetMaxOpenConns(1)
			done := make(chan error, 1)
			go func() {
				var err error
				if op == "command" {
					_, err = s.CreateCommandWithKey(t.Context(), "t", "d", "", nil)
				} else {
					_, err = s.RecordTelemetryContext(t.Context(), env)
				}
				done <- err
			}()
			select {
			case err := <-done:
				if err != nil && !(op == "duplicate" && IsTelemetryDuplicate(err)) {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				s.db.SetMaxOpenConns(2) // Release the old implementation before reporting the regression.
				<-done
				t.Fatal("write held the only transaction connection while waiting for another pool connection")
			}
		})
	}
}

func TestPostgresIdempotentCommandCreation(t *testing.T) {
	s := isolatedPostgresStore(t)
	const callers = 12
	ids := make(chan string, callers)
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cmd, err := s.CreateCommandWithKey(t.Context(), "t", "d", "request-1", []byte(`{"switch":"on","value":1}`))
			if err != nil {
				errs <- err
				return
			}
			ids <- cmd.ID
		}()
	}
	wg.Wait()
	close(ids)
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	var id string
	for got := range ids {
		if id == "" {
			id = got
		}
		if got != id {
			t.Errorf("retry created another command: %s != %s", got, id)
		}
	}
	var commands, events int
	if err := s.db.QueryRow(`SELECT count(*) FROM commands`).Scan(&commands); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow(`SELECT count(*) FROM command_events WHERE event_type='created'`).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if commands != 1 || events != 1 {
		t.Fatalf("commands=%d events=%d, want one of each", commands, events)
	}
	// JSONB comparison ignores object key ordering and whitespace.
	same, err := s.CreateCommandWithKey(t.Context(), "t", "d", "request-1", []byte(`{ "value":1, "switch":"on" }`))
	if err != nil || same.ID != id {
		t.Fatalf("equivalent retry: %+v %v", same, err)
	}
	if _, err = s.CreateCommandWithKey(t.Context(), "t", "d", "request-1", []byte(`{"switch":"off"}`)); err != ErrIdempotencyConflict {
		t.Fatalf("changed request error=%v", err)
	}
	if _, err = s.CreateDeviceContext(t.Context(), Device{TenantID: "t", DeviceID: "d2", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.CreateCommandWithKey(t.Context(), "t", "d2", "request-1", []byte(`{"switch":"on","value":1}`)); err != ErrIdempotencyConflict {
		t.Fatalf("changed device error=%v", err)
	}
	if _, err = s.CreateTenantContext(t.Context(), Tenant{ID: "t2", Name: "other"}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.CreateDeviceContext(t.Context(), Device{TenantID: "t2", DeviceID: "d", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	other, err := s.CreateCommandWithKey(t.Context(), "t2", "d", "request-1", []byte(`{}`))
	if err != nil || other.ID == id {
		t.Fatalf("tenant-scoped key: %+v %v", other, err)
	}
}

func TestPostgresContextWritesAndLookups(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.GetDeviceContext(ctx, "t", "d"); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetDeviceContext: %v", err)
	}
	if _, err := s.RecordTelemetryContext(ctx, contracts.Envelope{Payload: []byte(`{}`)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("RecordTelemetryContext: %v", err)
	}
	if _, err := s.CreateCommandWithKey(ctx, "t", "d", "key", nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("CreateCommandWithKey: %v", err)
	}
	if _, err := s.GetDeviceContext(t.Context(), "t", "missing"); !IsNotFound(err) {
		t.Fatalf("missing device: %v", err)
	}
	if err := s.db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetDeviceContext(t.Context(), "t", "d"); err == nil || IsNotFound(err) {
		t.Fatalf("database error hidden as missing device: %v", err)
	}
}

func TestCurrentSchemaInitializationIsRepeatable(t *testing.T) {
	s := isolatedPostgresStore(t)
	s.db.SetMaxOpenConns(2)
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { errs <- s.MigrateSchema(t.Context()) }()
	}
	for i := 0; i < 2; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := s.AuthenticateDeviceContext(t.Context(), "t", "d", "example-device-secret"); !ok || err != nil {
		t.Fatal("initialization changed the device credential")
	}
	cmd, err := s.CreateCommandWithKey(t.Context(), "t", "d", "request-key", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.db.ExecContext(t.Context(), `UPDATE commands SET status='sent' WHERE id=$1`, cmd.ID)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
		t.Fatalf("sent command without deadline: want check violation, got %v", err)
	}
}

func TestPostgresStartupCanSkipDDL(t *testing.T) {
	s := isolatedPostgresStore(t)
	var schema string
	if err := s.db.QueryRow(`SELECT current_schema()`).Scan(&schema); err != nil {
		t.Fatal(err)
	}
	scoped, err := url.Parse(os.Getenv("IOT_POSTGRES_TEST_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	query := scoped.Query()
	query.Set("search_path", schema)
	query.Set("default_transaction_read_only", "on")
	scoped.RawQuery = query.Encode()
	readOnly, err := OpenPostgresStore(scoped.String(), time.Minute, false)
	if err != nil {
		t.Fatal(err)
	}
	defer readOnly.Close()
	if _, err := readOnly.GetDeviceContext(t.Context(), "t", "d"); err != nil {
		t.Fatal(err)
	}
	if err := readOnly.MigrateSchema(t.Context()); err == nil {
		t.Fatal("read-only connection unexpectedly permitted DDL")
	}
}

func TestTenantOverviewWindow(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	start := time.Date(2026, 11, 30, 1, 37, 23, 0, time.UTC)
	for i, offset := range []time.Duration{-time.Microsecond, 0, time.Hour, 24*time.Hour - time.Microsecond, 24 * time.Hour} {
		_, err := s.db.ExecContext(ctx, `INSERT INTO telemetry_records(msg_id,tenant_id,device_id,ts,type,version,received_at) VALUES ($1,'t','d',1,'t','1',$2)`, fmt.Sprint(i), start.Add(offset))
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO commands (id,tenant_id,device_id,status,created_at) VALUES ('t-1','t','d','failed',$1),('t-2','t','d','acked',$1),('other','other','d','failed',$1)`, start)
	if err != nil {
		t.Fatal(err)
	}
	o, err := s.TenantOverview(ctx, "t", start)
	if err != nil || o.DeviceCount != 1 || o.CommandCount != 2 || o.UnsuccessfulCommands != 1 || len(o.HourlyTelemetry) != 24 {
		t.Fatalf("overview %+v, %v", o, err)
	}
	for i, v := range o.HourlyTelemetry {
		want := int64(0)
		if i == 0 || i == 1 || i == 23 {
			want = 1
		}
		if v != want {
			t.Fatalf("bucket %d: got %d, want %d", i, v, want)
		}
	}
}

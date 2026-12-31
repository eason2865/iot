package pipeline

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/instrument"
)

func admittedCommand(t *testing.T, s *testStore) command.Record {
	t.Helper()
	ctx := t.Context()
	created, err := s.CreateCommandWithKey(ctx, "t", "d", "", json.RawMessage(`{"switch":"on"}`))
	if err != nil {
		t.Fatal(err)
	}
	event := publishNotice(t, s)
	if event.ID != created.ID || event.Payload != nil || event.Result != nil {
		t.Fatalf("unexpected dispatch projection: %+v", event)
	}
	cmd, err := s.AdmitCommandDelivery(ctx, event, command.DeliveryLease)
	if err != nil || len(cmd.Payload) == 0 {
		t.Fatalf("delivery: %+v %v", cmd, err)
	}
	return cmd
}

func TestLateBrokerConfirmationCannotReopenAckWindow(t *testing.T) {
	for _, cause := range []string{"expiry", "revoked", "exhausted"} {
		t.Run(cause, func(t *testing.T) {
			s, ctx := isolatedPostgresStore(t), t.Context()
			meter := instrument.NewMetrics()
			s.AttachMetrics(meter)
			for _, sweepFirst := range []bool{true, false} {
				cmd := admittedCommand(t, s)
				err := s.db.QueryRow(`UPDATE commands SET
					delivery_lease_until=now()-interval '1 second',delivery_admitted_at=now()-interval '6 minutes',
					expires_at=CASE WHEN $2='expiry' THEN now() ELSE expires_at END,
					delivery_revoked=($2='revoked'),delivery_attempt=CASE WHEN $2='exhausted' THEN $3 ELSE delivery_attempt END
					WHERE id=$1 RETURNING delivery_attempt`, cmd.ID, cause, command.MaxDispatchAttempts).Scan(&cmd.DeliveryAttempt)
				if err != nil {
					t.Fatal(err)
				}
				sweep := func() {
					if _, _, err := s.RecoverStaleCommandsContext(ctx, s.CommandAckTimeout(), command.MaxDispatchAttempts); err != nil {
						t.Fatal(err)
					}
					if _, err := s.ExpireCommandsContext(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if sweepFirst {
					sweep()
				}
				for range 2 {
					if err := s.MarkCommandSentContext(ctx, cmd, s.CommandAckTimeout()); err != nil {
						t.Fatal(err)
					}
				}
				sweep()
				got, err := s.GetCommandContext(ctx, cmd.ID)
				if err != nil || got.TimeoutReason() != "delivery_unknown" || !got.DeadlineAt.IsZero() {
					t.Fatalf("sweep first=%v: %+v %v", sweepFirst, got, err)
				}
				result := contracts.CommandResult{Status: contracts.CommandStatusAcked}
				got, err = s.AckCommandResultContext(ctx, cmd.ID, "t", "d", result)
				if err != nil || got.TimeoutReason() != "delivery_unknown" || got.Result == nil {
					t.Fatal(got, err)
				}
				var events string
				if err = s.db.QueryRow(`SELECT string_agg(event_type,',' ORDER BY id) FROM command_events WHERE command_id=$1`, cmd.ID).Scan(&events); err != nil || events != "created,published,timeout,late_ack" {
					t.Fatal(events, err)
				}
			}
			if !strings.Contains(scrapeMetrics(t, meter), `iot_command_timeouts_total{reason="delivery_unknown"} 2`) {
				t.Fatal("expected one timeout per command")
			}
		})
	}
}

func TestOnlyNewDeliveryRenewsAckGrace(t *testing.T) {
	for _, step := range []string{"requeued", "republished", "swept", "readmitted"} {
		t.Run(step, func(t *testing.T) {
			s, ctx := storeWithAckTimeout(t, 20*time.Second), t.Context()
			cmd := admittedCommand(t, s)
			// At 21s the MQTT admission is outside grace, with ample TTL for Kafka retries.
			var first time.Time
			if err := s.db.QueryRow(`UPDATE commands SET delivery_admitted_at=now()-interval '21 seconds',
				delivery_lease_until=now()-interval '1 second' WHERE id=$1 RETURNING delivery_admitted_at`, cmd.ID).Scan(&first); err != nil {
				t.Fatal(err)
			}
			if n, ended, err := s.RecoverStaleCommandsContext(ctx, s.CommandAckTimeout(), command.MaxDispatchAttempts); err != nil || n != 1 || ended != 0 {
				t.Fatal(n, ended, err)
			}
			wantAdmission := first
			if step != "requeued" {
				notice := publishNotice(t, s)
				if step == "readmitted" {
					retry, err := s.AdmitCommandDelivery(ctx, notice, command.DeliveryLease)
					if err != nil || retry.DeliveryAttempt != 2 || !retry.UpdatedAt.After(first) {
						t.Fatal(retry, err)
					}
					wantAdmission = retry.UpdatedAt
					// Rule out protection by a live MQTT lease.
					if _, err := s.db.Exec(`UPDATE commands SET delivery_lease_until=now() WHERE id=$1`, cmd.ID); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := updateCurrentDevice(ctx, s, "t", "d", device.Update{Lifecycle: "disabled"}); err != nil {
				t.Fatal(err)
			}
			var admitted time.Time
			if err := s.db.QueryRow("SELECT delivery_admitted_at FROM commands WHERE id=$1", cmd.ID).Scan(&admitted); err != nil {
				t.Fatal(err)
			}
			if !admitted.Equal(wantAdmission) {
				t.Fatalf("admitted=%s want=%s", admitted, wantAdmission)
			}
			if step == "swept" {
				if n, ended, err := s.RecoverStaleCommandsContext(ctx, s.CommandAckTimeout(), command.MaxDispatchAttempts); err != nil || n != 0 || ended != 1 {
					t.Fatal(n, ended, err)
				}
			}
			got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: contracts.CommandStatusAcked})
			if err != nil || got.Result == nil || got.Result.Status != contracts.CommandStatusAcked {
				t.Fatal(got, err)
			}
			if step == "readmitted" {
				if got.Status != contracts.CommandStatusAcked {
					t.Fatal(got)
				}
			} else if got.TimeoutReason() != "delivery_unknown" {
				t.Fatal(got)
			}
		})
	}
}

func TestCommandClockObservedAfterLock(t *testing.T) {
	for _, source := range []string{"broker", "device"} {
		t.Run(source, func(t *testing.T) {
			s := isolatedPostgresStore(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := admittedCommand(t, s)
			tx, err := s.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			var pid int
			if err = tx.QueryRow(`SELECT pg_backend_pid() FROM commands WHERE id=$1 FOR UPDATE`, cmd.ID).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				if source == "broker" {
					done <- s.MarkCommandSentContext(ctx, cmd, time.Minute)
					return
				}
				_, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: contracts.CommandStatusAcked})
				done <- err
			}()
			// Put the deadline strictly between query start and lock acquisition,
			// without needing a fixed wall-clock delay to reproduce the race.
			for {
				var waiting bool
				if err = s.db.QueryRowContext(ctx, "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))", pid).Scan(&waiting); err != nil {
					t.Fatal(err)
				}
				if waiting {
					break
				}
				time.Sleep(time.Millisecond)
			}
			if _, err = tx.Exec(`UPDATE commands SET expires_at=clock_timestamp(),delivery_lease_until=clock_timestamp() WHERE id=$1`, cmd.ID); err != nil {
				t.Fatal(err)
			}
			if err = tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err = <-done; err != nil {
				t.Fatal(err)
			}
			if _, err = s.ExpireCommandsContext(ctx); err != nil {
				t.Fatal(err)
			}
			if got, err := s.GetCommandContext(ctx, cmd.ID); err != nil || got.TimeoutReason() != "delivery_unknown" {
				t.Fatalf("stale database time: %+v %v", got, err)
			}
			var events string
			if err := s.db.QueryRowContext(ctx, `SELECT string_agg(e.event_type,',' ORDER BY e.id)
				FROM command_events e JOIN commands c ON e.command_id=c.id
				WHERE c.id=$1 AND e.created_at>=c.expires_at AND e.created_at=c.updated_at`, cmd.ID).Scan(&events); err != nil {
				t.Fatal(err)
			}
			want := "timeout"
			if source == "device" {
				want += ",late_ack"
			}
			if events != want {
				t.Fatalf("events at post-lock decision time: got %q, want %q", events, want)
			}
		})
	}
}

func TestShortDeliveryLeaseDefersToRecovery(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	cmd := admittedCommand(t, s)
	cmd.DeliveryUntil = time.Now().Add(9 * time.Second)
	reader := new(commitCount)
	client := &reconnectClient{}
	client.connected.Store(true)
	w := Worker{store: s, mqtt: client, downlink: testDownlink(client), commandReader: reader, ackTimeout: time.Minute}
	w.readiness.confirm(w.readiness.reset())
	msg := kafka.Message{Offset: 7}
	msg.Value, _ = json.Marshal(cmd.Notice())
	if err := w.deliverCommand(ctx, msg, cmd, time.Now()); err != nil {
		t.Fatal(err)
	}
	if reader.n != 1 || client.calls.Load() != 0 {
		t.Fatalf("committed=%d calls=%d", reader.n, client.calls.Load())
	}
	if _, err := s.db.Exec(`UPDATE commands SET delivery_lease_until=now() WHERE id=$1`, cmd.ID); err != nil {
		t.Fatal(err)
	}
	if n, _, err := s.RecoverStaleCommandsContext(ctx, time.Minute, command.MaxDispatchAttempts); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if err := w.handleCommand(ctx, msg); err != nil || client.calls.Load() != 0 {
		t.Fatal("consumed sequence repeated", err)
	}
	msg.Offset++
	msg.Value, _ = json.Marshal(publishNotice(t, s).Notice())
	if err := w.handleCommand(ctx, msg); err != nil || client.calls.Load() != 1 || reader.n != 3 {
		t.Fatalf("recovered publish: committed=%d calls=%d err=%v", reader.n, client.calls.Load(), err)
	}
}

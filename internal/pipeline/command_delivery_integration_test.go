package pipeline

import (
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/instrument"
)

func checkNoCommandWork(t *testing.T, s *testStore, id string) {
	t.Helper()
	var clear bool
	if err := s.db.QueryRow(`SELECT notification_published_at IS NULL AND dispatch_lease_until IS NULL
	 AND delivery_lease_until IS NULL FROM commands WHERE id=$1`, id).Scan(&clear); err != nil || !clear {
		t.Fatalf("command %s retained pending work: %v", id, err)
	}
}

func TestRevocationSeparatesAdmittedAndPendingDownlinks(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	newCommand := func() command.Record {
		t.Helper()
		cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		cmd = claimNotice(t, s, cmd.ID)
		if err := s.MarkCommandPublishedContext(ctx, cmd.ID, cmd.DispatchAttempts); err != nil {
			t.Fatal(err)
		}
		return cmd
	}
	pending, earlyAck, sent := newCommand(), newCommand(), newCommand()
	for _, event := range []*command.Record{&earlyAck, &sent} {
		var err error
		*event, err = s.AdmitCommandDelivery(ctx, *event, command.DeliveryLease)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.AdmitCommandDelivery(ctx, *event, command.DeliveryLease); !contracts.IsNotFound(err) {
			t.Fatalf("second worker admitted the same attempt: %v", err)
		}
	}
	if err := updateCurrentDevice(ctx, s, "t", "d", device.Update{Revoke: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AdmitCommandDelivery(ctx, pending, command.DeliveryLease); !contracts.IsNotFound(err) {
		t.Fatalf("revoked pending downlink admitted: %v", err)
	}
	result := contracts.CommandResult{Status: contracts.CommandStatusAcked}
	if _, err := s.AckCommandResultContext(ctx, earlyAck.ID, earlyAck.TenantID, earlyAck.DeviceID, result); err != nil {
		t.Fatal(err)
	}
	for _, admission := range []command.Record{earlyAck, sent} {
		if err := s.MarkCommandSentContext(ctx, admission, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	for _, item := range []struct {
		command command.Record
		want    contracts.CommandStatus
	}{{pending, contracts.CommandStatusFailed}, {earlyAck, contracts.CommandStatusAcked}, {sent, contracts.CommandStatusSent}} {
		checkNoCommandWork(t, s, item.command.ID)
		got, err := s.GetCommandContext(ctx, item.command.ID)
		if err != nil || got.Status != item.want {
			t.Errorf("command %s status=%s want=%s err=%v", item.command.ID, got.Status, item.want, err)
		}
	}
}

func TestConcurrentDisableAndDeliveryAdmissionAgree(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	for i := 0; i < 12; i++ {
		if err := updateCurrentDevice(ctx, s, "t", "d", device.Update{Lifecycle: "active"}); err != nil {
			t.Fatal(err)
		}
		cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		cmd = claimNotice(t, s, cmd.ID)
		var admitted command.Record
		var admitErr, disableErr error
		var calls sync.WaitGroup
		ready := make(chan struct{})
		calls.Go(func() {
			<-ready
			admitted, admitErr = s.AdmitCommandDelivery(ctx, cmd, command.DeliveryLease)
		})
		calls.Go(func() {
			<-ready
			disableErr = updateCurrentDevice(ctx, s, "t", "d", device.Update{Lifecycle: "disabled"})
		})
		close(ready)
		calls.Wait()
		if disableErr != nil || (admitErr != nil && !contracts.IsNotFound(admitErr)) {
			t.Fatalf("disable=%v admit=%v", disableErr, admitErr)
		}
		want := contracts.CommandStatusFailed
		if admitErr == nil {
			if err := s.MarkCommandSentContext(ctx, admitted, time.Minute); err != nil {
				t.Fatal(err)
			}
			want = contracts.CommandStatusSent
		}
		stored, err := s.GetCommandContext(ctx, cmd.ID)
		if err != nil || stored.Status != want {
			t.Fatalf("admission=%v command status=%s want=%s err=%v", admitErr, stored.Status, want, err)
		}
	}
}

func TestStaleDeliveryAdmissionRecoveredAndFenced(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	cmd = claimNotice(t, s, cmd.ID)
	older, err := s.AdmitCommandDelivery(ctx, cmd, command.DeliveryLease)
	if err != nil {
		t.Fatal(err)
	}
	staleBefore := time.Minute
	requeued, ended, err := s.RecoverStaleCommandsContext(ctx, staleBefore, command.MaxDispatchAttempts)
	if err != nil || requeued != 0 || ended != 0 {
		t.Fatalf("live lease reaped: requeued=%d ended=%d err=%v", requeued, ended, err)
	}
	if _, err = s.db.ExecContext(ctx, `UPDATE commands SET delivery_lease_until=NOW()-interval '1s' WHERE id=$1`, cmd.ID); err != nil {
		t.Fatal(err)
	}
	requeued, ended, err = s.RecoverStaleCommandsContext(ctx, staleBefore, command.MaxDispatchAttempts)
	if err != nil || requeued != 1 || ended != 0 {
		t.Fatalf("abandoned lease not recovered: requeued=%d ended=%d err=%v", requeued, ended, err)
	}
	claimed, err := s.ClaimCommandsForDispatchContext(ctx, 1, time.Minute)
	if err != nil || len(claimed) != 1 || claimed[0].ID != cmd.ID {
		t.Fatalf("dispatcher must retry the same command: %+v, %v", claimed, err)
	}
	if _, err := s.AdmitCommandDelivery(ctx, cmd, command.DeliveryLease); !contracts.IsNotFound(err) {
		t.Fatalf("old Kafka generation admitted: %v", err)
	}
	newer, err := s.AdmitCommandDelivery(ctx, claimed[0], command.DeliveryLease)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.MarkCommandSentContext(ctx, older, time.Minute); err != nil {
		t.Fatal(err)
	}
	current, err := s.GetCommandContext(ctx, cmd.ID)
	if err != nil || current.Status == contracts.CommandStatusSent {
		t.Fatalf("older completion overwrote new admission: %+v, %v", current, err)
	}
	if err = s.MarkCommandSentContext(ctx, newer, time.Minute); err != nil {
		t.Fatal(err)
	}
	current, err = s.GetCommandContext(ctx, cmd.ID)
	if err != nil || current.Status != contracts.CommandStatusSent {
		t.Fatalf("current admission not completed: %+v, %v", current, err)
	}
}

func TestRevokedAbandonedDeliveryCannotRetryAfterReactivation(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	cmd = claimNotice(t, s, cmd.ID)
	if _, err = s.AdmitCommandDelivery(ctx, cmd, command.DeliveryLease); err != nil {
		t.Fatal(err)
	}
	for _, lifecycle := range []string{"disabled", "active"} {
		if err = updateCurrentDevice(ctx, s, "t", "d", device.Update{Lifecycle: lifecycle}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = s.db.ExecContext(ctx, `UPDATE commands SET delivery_lease_until=NOW()-interval '1s' WHERE id=$1`, cmd.ID); err != nil {
		t.Fatal(err)
	}
	stale := time.Minute
	requeued, ended, err := s.RecoverStaleCommandsContext(ctx, stale, command.MaxDispatchAttempts)
	if err != nil || requeued != 0 || ended != 0 {
		t.Fatalf("revoked admission must wait for possible ACK: requeued=%d ended=%d err=%v", requeued, ended, err)
	}
	if _, err := s.AdmitCommandDelivery(ctx, cmd, command.DeliveryLease); !contracts.IsNotFound(err) {
		t.Fatalf("revoked admission retried after activation: %v", err)
	}
	requeued, ended, err = s.RecoverStaleCommandsContext(ctx, 0, command.MaxDispatchAttempts)
	if err != nil || requeued != 0 || ended != 1 {
		t.Fatalf("revoked admission did not expire: requeued=%d ended=%d err=%v", requeued, ended, err)
	}
	got, err := s.GetCommandContext(ctx, cmd.ID)
	if err != nil || got.Status != contracts.CommandStatusTimeout {
		t.Fatalf("unknown delivery outcome should be timeout: %+v, %v", got, err)
	}
}

func TestIdempotentCreateSurvivesDeviceDisable(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "same-key", json.RawMessage(`{"value":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if err = updateCurrentDevice(ctx, s, "t", "d", device.Update{Lifecycle: "disabled"}); err != nil {
		t.Fatal(err)
	}
	retry, err := s.CreateCommandWithKey(ctx, "t", "d", "same-key", json.RawMessage(`{"value":1.00}`))
	if err != nil || retry.ID != cmd.ID || retry.Status != contracts.CommandStatusFailed {
		t.Fatalf("disabled device masked original idempotent result: %+v, %v", retry, err)
	}
	if _, err = s.CreateCommandWithKey(ctx, "t", "d", "same-key", json.RawMessage(`{"value":2}`)); !errors.Is(err, command.ErrIdempotencyConflict) {
		t.Fatalf("disabled device masked idempotency conflict: %v", err)
	}
	if _, err = s.CreateCommandWithKey(ctx, "t", "d", "new-key", nil); !contracts.IsNotFound(err) {
		t.Fatalf("disabled device accepted a new command: %v", err)
	}
}

func TestAckDeadlineUsesDatabaseClock(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	cmd = claimNotice(t, s, cmd.ID)
	cmd, err = s.AdmitCommandDelivery(ctx, cmd, command.DeliveryLease)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.MarkCommandSentContext(ctx, cmd, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	sent, err := s.GetCommandContext(ctx, cmd.ID)
	if err != nil || sent.DeadlineAt.Sub(sent.UpdatedAt) != 30*time.Second {
		t.Fatalf("deadline: %+v %v", sent, err)
	}
	if count, err := s.ExpireCommandsContext(ctx); err != nil || count != 0 {
		t.Fatalf("expired=%d %v", count, err)
	}
	got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: contracts.CommandStatusAcked})
	if err != nil || got.Status != contracts.CommandStatusAcked || !got.UpdatedAt.Before(sent.DeadlineAt) {
		t.Fatalf("on-time result: %+v %v", got, err)
	}
}

func TestLateResultBeforeExpiryScan(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	for _, status := range []contracts.CommandStatus{contracts.CommandStatusAcked, contracts.CommandStatusFailed} {
		t.Run(string(status), func(t *testing.T) {
			cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
			if err != nil {
				t.Fatal(err)
			}
			cmd = claimNotice(t, s, cmd.ID)
			cmd, err = s.AdmitCommandDelivery(ctx, cmd, command.DeliveryLease)
			if err != nil {
				t.Fatal(err)
			}
			if err = s.MarkCommandSentContext(ctx, cmd, time.Minute); err != nil {
				t.Fatal(err)
			}
			if _, err = s.db.Exec("UPDATE commands SET deadline_at=now()-interval '10 minutes' WHERE id=$1", cmd.ID); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: status})
				if err != nil || got.Status != contracts.CommandStatusTimeout || got.TimeoutReason() != "ack_deadline_elapsed" || got.Result == nil || got.Result.Status != status {
					t.Fatalf("late result: %+v err=%v", got, err)
				}
			}
			if n, err := s.ExpireCommandsContext(ctx); err != nil || n != 0 {
				t.Fatalf("subsequent expiry transitioned %d commands: %v", n, err)
			}
			var events string
			if err := s.db.QueryRow(`SELECT string_agg(event_type,',' ORDER BY id) FROM command_events WHERE command_id=$1`, cmd.ID).Scan(&events); err != nil || events != "created,delivered,timeout,late_ack" {
				t.Fatalf("events=%q err=%v", events, err)
			}
		})
	}
}

func TestDispatchWindowSurvivesRetryAndKafkaDelay(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	for _, ttl := range []int32{0, -1, 86401} {
		if _, err := s.CreateCommandWithTTL(ctx, "t", "d", "", nil, &ttl); !errors.Is(err, contracts.ErrInvalidPayload) {
			t.Fatalf("ttl=%d: %v", ttl, err)
		}
	}
	ttl := int32(60)
	create := func() command.Record {
		c, err := s.CreateCommandWithTTL(ctx, "t", "d", "expiry-test", nil, &ttl)
		if err != nil || c.ExpiresAt.Sub(c.CreatedAt) != time.Minute {
			t.Fatalf("command=%+v err=%v", c, err)
		}
		return c
	}
	cmd := create()
	if retry := create(); retry.ID != cmd.ID || !retry.ExpiresAt.Equal(cmd.ExpiresAt) {
		t.Fatal("retry extended deadline")
	}
	ttl++
	if _, err := s.CreateCommandWithTTL(ctx, "t", "d", "expiry-test", nil, &ttl); !errors.Is(err, command.ErrIdempotencyConflict) {
		t.Fatalf("changed TTL: %v", err)
	}
	claimed, err := s.ClaimCommandsForDispatchContext(ctx, 1, time.Minute)
	if err != nil || len(claimed) != 1 {
		t.Fatal(claimed, err)
	}
	if err = s.MarkCommandPublishedContext(ctx, cmd.ID, claimed[0].DispatchAttempts); err != nil {
		t.Fatal(err)
	}
	pending, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
	if err != nil || pending.ExpiresAt.Sub(pending.CreatedAt) != 5*time.Minute {
		t.Fatal(pending, err)
	}
	if _, err = s.db.Exec("UPDATE commands SET expires_at=expires_at-interval '1 day',created_at=created_at-interval '1 day',next_dispatch_at=now()"); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.ClaimCommandsForDispatchContext(ctx, 2, time.Minute); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	if _, err = s.AdmitCommandDelivery(ctx, claimed[0], command.DeliveryLease); !contracts.IsNotFound(err) {
		t.Fatal("admitted expired Kafka record", err)
	}
	if n, err := s.ExpireCommandsContext(ctx); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	checkNoCommandWork(t, s, cmd.ID)
	checkNoCommandWork(t, s, pending.ID)
	var events int
	if err = s.db.QueryRow("SELECT count(*) FROM command_events WHERE event_type='expired' AND detail->>'reason'='dispatch_window_elapsed'").Scan(&events); err != nil || events != 2 {
		t.Fatal(events, err)
	}
	got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: contracts.CommandStatusAcked})
	if !errors.Is(err, command.ErrAcknowledgementConflict) {
		t.Fatal(got, err)
	}
}

func TestDispatchExpiryDoesNotShortenAckDeadline(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	cmd = claimNotice(t, s, cmd.ID)
	cmd, err = s.AdmitCommandDelivery(ctx, cmd, command.DeliveryLease)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("UPDATE commands SET expires_at=now()"); err != nil {
		t.Fatal(err)
	}
	for _, sent := range []bool{false, true} {
		if sent {
			if err = s.MarkCommandSentContext(ctx, cmd, time.Minute); err != nil {
				t.Fatal(err)
			}
		}
		if n, err := s.ExpireCommandsContext(ctx); err != nil || n != 0 {
			t.Fatal(sent, n, err)
		}
	}
	got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: contracts.CommandStatusAcked})
	if err != nil || got.Status != contracts.CommandStatusAcked {
		t.Fatal(got, err)
	}
}

func TestCommandResultRequiresDeliveryAdmission(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	for _, status := range []contracts.CommandStatus{contracts.CommandStatusCreated, contracts.CommandStatusPublished} {
		for _, result := range []contracts.CommandStatus{contracts.CommandStatusAcked, contracts.CommandStatusFailed} {
			t.Run(string(status)+"/"+string(result), func(t *testing.T) {
				cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
				if err != nil {
					t.Fatal(err)
				}
				if status == contracts.CommandStatusPublished {
					claimed, err := s.ClaimCommandsForDispatchContext(ctx, 1, time.Minute)
					if err != nil || len(claimed) != 1 || claimed[0].ID != cmd.ID {
						t.Fatal(claimed, err)
					}
					cmd = claimed[0]
					if err := s.MarkCommandPublishedContext(ctx, cmd.ID, cmd.DispatchAttempts); err != nil {
						t.Fatal(err)
					}
				}
				ack := contracts.CommandResult{Status: result}
				_, err = s.AckCommandResultContext(ctx, cmd.ID, "t", "d", ack)
				if !errors.Is(err, command.ErrAcknowledgementConflict) || !IsPermanentAckError(err) {
					t.Fatalf("unattempted ACK must be permanent: %v", err)
				}
				var untouched bool
				if err := s.db.QueryRow(`SELECT status=$2 AND result IS NULL AND delivery_attempt=0
 AND NOT EXISTS (SELECT FROM command_ack WHERE command_id=$1)
 AND NOT EXISTS (SELECT FROM command_events WHERE command_id=$1 AND event_type NOT IN ('created','published'))
 FROM commands WHERE id=$1`, cmd.ID, status).Scan(&untouched); err != nil || !untouched {
					t.Fatalf("unattempted ACK changed command: %v", err)
				}
				if status == contracts.CommandStatusCreated {
					cmd = claimNotice(t, s, cmd.ID)
				}
				admitted, err := s.AdmitCommandDelivery(ctx, cmd, command.DeliveryLease)
				if err != nil {
					t.Fatal(err)
				}
				for range 2 {
					got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", ack)
					if err != nil || got.Status != result || got.Result == nil || got.Result.Status != result {
						t.Fatalf("fast ACK failed: %+v err=%v", got, err)
					}
				}
				if err := s.MarkCommandSentContext(ctx, admitted, time.Minute); err != nil {
					t.Fatal(err)
				}
				var durable bool
				if err := s.db.QueryRow(`SELECT status=$2 AND (SELECT count(*) FROM command_ack WHERE command_id=$1)=1
 AND (SELECT count(*) FROM command_events WHERE command_id=$1 AND event_type=$2)=1
 FROM commands WHERE id=$1`, cmd.ID, result).Scan(&durable); err != nil || !durable {
					t.Fatalf("fast ACK was overwritten or duplicated: %v", err)
				}
			})
		}
	}
}

func TestUnconfirmedDeliveryWindowClosesBeforeOrAfterSweep(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	meter := instrument.NewMetrics()
	s.AttachMetrics(meter)
	for _, sweepFirst := range []bool{true, false} {
		cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		cmd = claimNotice(t, s, cmd.ID)
		if _, err = s.AdmitCommandDelivery(ctx, cmd, command.DeliveryLease); err != nil {
			t.Fatal(err)
		}
		if err = updateCurrentDevice(ctx, s, "t", "d", device.Update{Lifecycle: "disabled"}); err != nil {
			t.Fatal(err)
		}
		if _, err = s.db.Exec(`UPDATE commands SET created_at=now()-interval '6 minutes',expires_at=now()-interval '1 minute',delivery_lease_until=now()-interval '5 minutes' WHERE id=$1`, cmd.ID); err != nil {
			t.Fatal(err)
		}
		if sweepFirst {
			if n, err := s.ExpireCommandsContext(ctx); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			got, err := s.GetCommandContext(ctx, cmd.ID)
			if err != nil || got.TimeoutReason() != "delivery_unknown" || got.Result != nil {
				t.Fatal(got, err)
			}
		}
		got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: contracts.CommandStatusAcked})
		if err != nil || got.Status != contracts.CommandStatusTimeout || got.Result == nil || got.TimeoutReason() != "delivery_unknown" {
			t.Fatal(got, err)
		}
		if n, err := s.ExpireCommandsContext(ctx); err != nil || n != 0 {
			t.Fatal(n, err)
		}
		var unknown, late int
		if err = s.db.QueryRow(`SELECT count(*) FILTER(WHERE event_type='timeout' AND detail->>'reason'='delivery_unknown'),
		count(*) FILTER(WHERE event_type='late_ack') FROM command_events WHERE command_id=$1`, cmd.ID).Scan(&unknown, &late); err != nil || unknown != 1 || late != 1 {
			t.Fatal(unknown, late, err)
		}
		if err = updateCurrentDevice(ctx, s, "t", "d", device.Update{Lifecycle: "active"}); err != nil {
			t.Fatal(err)
		}
	}
	w := httptest.NewRecorder()
	meter.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), `iot_command_timeouts_total{reason="delivery_unknown"} 2`) {
		t.Fatal("expected one unknown outcome per command")
	}
}

func TestAbandonedDeliveryResultIndependentOfSweep(t *testing.T) {
	for _, sweepFirst := range []bool{true, false} {
		s, ctx := isolatedPostgresStore(t), t.Context()
		ttl := int32(3600)
		cmd, err := s.CreateCommandWithTTL(ctx, "t", "d", "", nil, &ttl)
		if err != nil {
			t.Fatal(err)
		}
		cmd = claimNotice(t, s, cmd.ID)
		if _, err = s.AdmitCommandDelivery(ctx, cmd, command.DeliveryLease); err != nil {
			t.Fatal(err)
		}
		if err = updateCurrentDevice(ctx, s, "t", "d", device.Update{Lifecycle: "disabled"}); err != nil {
			t.Fatal(err)
		}
		if _, err = s.db.Exec(`UPDATE commands SET delivery_lease_until=now()-interval '5 minutes',delivery_admitted_at=now()-interval '6 minutes' WHERE id=$1`, cmd.ID); err != nil {
			t.Fatal(err)
		}
		sweep := func() {
			if _, _, err := s.RecoverStaleCommandsContext(ctx, s.CommandAckTimeout(), command.MaxDispatchAttempts); err != nil {
				t.Fatal(err)
			}
		}
		if sweepFirst {
			sweep()
		}
		got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: contracts.CommandStatusAcked})
		if err != nil || got.Status != contracts.CommandStatusTimeout {
			t.Fatalf("sweep first=%v result=%+v err=%v", sweepFirst, got, err)
		}
		sweep()
		var late, unknown int
		if err = s.db.QueryRow(`SELECT count(*) FILTER(WHERE event_type='late_ack'),count(*) FILTER(WHERE event_type='timeout' AND detail->>'reason'='delivery_unknown') FROM command_events WHERE command_id=$1`, cmd.ID).Scan(&late, &unknown); err != nil || late != 1 || unknown != 1 {
			t.Fatalf("late=%d timeout=%d err=%v", late, unknown, err)
		}
	}
}

func TestUnclaimedPublicationRetriesWithinDefaultTTL(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec(`UPDATE commands SET status='published',dispatch_attempts=1,notification_published_at=now()-interval '31 seconds' WHERE id=$1`, cmd.ID); err != nil {
		t.Fatal(err)
	}
	n, ended, err := s.RecoverStaleCommandsContext(ctx, s.CommandAckTimeout(), command.MaxDispatchAttempts)
	if err != nil || n != 1 || ended != 0 {
		t.Fatal(n, ended, err)
	}
}

func claimNotice(t *testing.T, s *testStore, id string) command.Record {
	t.Helper()
	rows, err := s.ClaimCommandsForDispatchContext(t.Context(), 1, time.Minute)
	if err != nil || len(rows) != 1 || rows[0].ID != id {
		t.Fatalf("claim %s: %v %v", id, rows, err)
	}
	return rows[0]
}

func publishNotice(t testing.TB, s *testStore) command.Record {
	t.Helper()
	rows, err := s.ClaimCommandsForDispatchContext(t.Context(), 1, time.Minute)
	if err != nil || len(rows) != 1 {
		t.Fatalf("claim: %v %v", rows, err)
	}
	event := rows[0]
	if err := s.MarkCommandPublishedContext(t.Context(), event.ID, event.DispatchAttempts); err != nil {
		t.Fatal(err)
	}
	return event
}

func TestDelayedKafkaNotificationSurvivesRedispatch(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	if _, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil); err != nil {
		t.Fatal(err)
	}
	first := publishNotice(t, s)
	// At 30s the dispatcher repeats the notification. Kafka delivers the
	// original at 35s, before the second one can reach a worker.
	if _, err := s.db.Exec(`UPDATE commands SET notification_published_at=now()-interval '30 seconds'`); err != nil {
		t.Fatal(err)
	}
	if n, _, err := s.RecoverStaleCommandsContext(ctx, s.CommandAckTimeout(), command.MaxDispatchAttempts); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	next := publishNotice(t, s)
	if _, err := s.db.Exec(`UPDATE commands SET created_at=now()-interval '35 seconds',expires_at=now()+interval '265 seconds',notification_published_at=now()-interval '5 seconds'`); err != nil {
		t.Fatal(err)
	}
	w := Worker{store: s}
	admitted, ok, err := w.commandForDelivery(ctx, first)
	if err != nil || !ok || admitted.DeliveryAttempt != 1 {
		t.Fatalf("first delayed notice rejected: admitted=%v err=%v", ok, err)
	}
	if _, ok, err := w.commandForDelivery(ctx, next); ok || err != nil {
		t.Fatal("duplicate admitted", ok, err)
	}
	if err := s.MarkCommandSentContext(ctx, admitted, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := w.commandForDelivery(ctx, next); ok || err != nil {
		t.Fatal("sent command redelivered", ok, err)
	}
	result, err := s.AckCommandResultContext(ctx, first.ID, "t", "d", contracts.CommandResult{Status: contracts.CommandStatusAcked})
	if err != nil || result.Status != contracts.CommandStatusAcked {
		t.Fatal(result, err)
	}
}

func TestNotificationBudgetAndDeliveryFence(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	if _, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil); err != nil {
		t.Fatal(err)
	}
	var notices []command.Record
	for i := 0; i < command.MaxDispatchAttempts; i++ {
		notices = append(notices, publishNotice(t, s))
		if _, err := s.db.Exec("UPDATE commands SET notification_published_at=now()-interval '31 seconds'"); err != nil {
			t.Fatal(err)
		}
		if _, ended, err := s.RecoverStaleCommandsContext(ctx, s.CommandAckTimeout(), command.MaxDispatchAttempts); err != nil || ended != 0 {
			t.Fatal(ended, err)
		}
	}
	future := notices[0]
	future.DispatchAttempts = command.MaxDispatchAttempts + 1
	if _, err := s.AdmitCommandDelivery(ctx, future, command.DeliveryLease); !contracts.IsNotFound(err) {
		t.Fatal("unknown dispatch admitted", err)
	}
	// Even when all reminders have been sent, exactly one can win.
	var winners int
	results := make(chan error, len(notices))
	for _, event := range notices {
		go func() { _, err := s.AdmitCommandDelivery(ctx, event, command.DeliveryLease); results <- err }()
	}
	for range notices {
		if err := <-results; err == nil {
			winners++
		} else if !contracts.IsNotFound(err) {
			t.Error(err)
		}
	}
	if winners != 1 {
		t.Fatalf("%d admissions", winners)
	}
	if _, err := s.db.Exec("UPDATE commands SET delivery_lease_until=now()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	if n, ended, err := s.RecoverStaleCommandsContext(ctx, s.CommandAckTimeout(), command.MaxDispatchAttempts); err != nil || n != 1 || ended != 0 {
		t.Fatal(n, ended, err)
	}
	retry := publishNotice(t, s)
	for _, old := range notices {
		if _, err := s.AdmitCommandDelivery(ctx, old, command.DeliveryLease); !contracts.IsNotFound(err) {
			t.Fatal("consumed reminder admitted", old.DispatchAttempts, err)
		}
	}
	if cmd, err := s.AdmitCommandDelivery(ctx, retry, command.DeliveryLease); err != nil || cmd.DeliveryAttempt != 2 {
		t.Fatal(cmd, err)
	}
}

func TestFailedReminderCannotInvalidatePublishedNotice(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	if _, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil); err != nil {
		t.Fatal(err)
	}
	first := publishNotice(t, s)
	// Later producer attempts failed. The first publication is still queued.
	if _, err := s.db.Exec(`UPDATE commands SET status='created',dispatch_attempts=$1,next_dispatch_at=now()-interval '1 minute'`, command.MaxDispatchAttempts); err != nil {
		t.Fatal(err)
	}
	if n, ended, err := s.RecoverStaleCommandsContext(ctx, s.CommandAckTimeout(), command.MaxDispatchAttempts); err != nil || n != 0 || ended != 0 {
		t.Fatal(n, ended, err)
	}
	if _, err := s.AdmitCommandDelivery(ctx, first, command.DeliveryLease); err != nil {
		t.Fatal(err)
	}
}

func TestFinalRedispatchSurvivesShortAckWindow(t *testing.T) {
	for _, outcome := range []string{"publish", "ack", "backoff"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, s := t.Context(), storeWithAckTimeout(t, time.Second)
			cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.AdmitCommandDelivery(ctx, claimNotice(t, s, cmd.ID), time.Minute); err != nil {
				t.Fatal(err)
			}
			if _, err = s.db.Exec(`UPDATE commands SET delivery_lease_until=now()-interval '1s' WHERE id=$1`, cmd.ID); err != nil {
				t.Fatal(err)
			}
			if n, _, err := s.RecoverStaleCommandsContext(ctx, s.CommandAckTimeout(), command.MaxDispatchAttempts); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			for i := 1; i < command.MaxDispatchAttempts; i++ {
				notice := claimNotice(t, s, cmd.ID)
				if err := s.RescheduleCommandContext(ctx, cmd.ID, notice.DispatchAttempts, 0); err != nil {
					t.Fatal(err)
				}
			}
			final := claimNotice(t, s, cmd.ID)
			if outcome == "backoff" {
				if err := s.RescheduleCommandContext(ctx, cmd.ID, final.DispatchAttempts, time.Minute); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.db.Exec(`UPDATE commands SET delivery_admitted_at=now()-interval '2s' WHERE id=$1`, cmd.ID); err != nil {
				t.Fatal(err)
			}
			if outcome == "ack" {
				got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: contracts.CommandStatusAcked})
				if err != nil || got.Status != contracts.CommandStatusAcked {
					t.Fatalf("ACK: %s %v", got.Status, err)
				}
				checkNoCommandWork(t, s, cmd.ID)
				return
			}
			want := int64(0)
			if outcome == "backoff" {
				want = 1
			}
			if _, n, err := s.RecoverStaleCommandsContext(ctx, s.CommandAckTimeout(), command.MaxDispatchAttempts); err != nil || n != want {
				t.Fatalf("timed out=%d want=%d err=%v", n, want, err)
			}
			if outcome == "publish" {
				if err := s.MarkCommandPublishedContext(ctx, cmd.ID, final.DispatchAttempts); err != nil {
					t.Fatal(err)
				}
				if _, err := s.AdmitCommandDelivery(ctx, final, time.Minute); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

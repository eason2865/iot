package platform

import (
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/ota"
)

func TestRevocationSeparatesAdmittedAndPendingDownlinks(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	newCommand := func() Command {
		t.Helper()
		cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		return cmd
	}
	pending, earlyAck, sent := newCommand(), newCommand(), newCommand()
	for _, event := range []*Command{&earlyAck, &sent} {
		var err error
		*event, err = s.AdmitCommandDelivery(ctx, *event, commandDeliveryLease)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.AdmitCommandDelivery(ctx, *event, commandDeliveryLease); !IsNotFound(err) {
			t.Fatalf("second worker admitted the same attempt: %v", err)
		}
	}
	if err := s.UpdateFleetDevice(ctx, "t", "d", device.Update{Revoke: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AdmitCommandDelivery(ctx, pending, commandDeliveryLease); !IsNotFound(err) {
		t.Fatalf("revoked pending downlink admitted: %v", err)
	}
	result := contracts.CommandResult{Status: contracts.CommandStatusAcked}
	if _, err := s.AckCommandResultContext(ctx, earlyAck.ID, earlyAck.TenantID, earlyAck.DeviceID, result); err != nil {
		t.Fatal(err)
	}
	for _, admission := range []Command{earlyAck, sent} {
		if err := s.MarkCommandSentContext(ctx, admission, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	for _, item := range []struct {
		command Command
		want    contracts.CommandStatus
	}{{pending, CommandStatusFailed}, {earlyAck, CommandStatusAcked}, {sent, CommandStatusSent}} {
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
		if err := s.UpdateFleetDevice(ctx, "t", "d", device.Update{Lifecycle: "active"}); err != nil {
			t.Fatal(err)
		}
		cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		var admitted Command
		var admitErr, disableErr error
		var calls sync.WaitGroup
		ready := make(chan struct{})
		calls.Go(func() {
			<-ready
			admitted, admitErr = s.AdmitCommandDelivery(ctx, cmd, commandDeliveryLease)
		})
		calls.Go(func() {
			<-ready
			disableErr = s.UpdateFleetDevice(ctx, "t", "d", device.Update{Lifecycle: "disabled"})
		})
		close(ready)
		calls.Wait()
		if disableErr != nil || (admitErr != nil && !IsNotFound(admitErr)) {
			t.Fatalf("disable=%v admit=%v", disableErr, admitErr)
		}
		want := CommandStatusFailed
		if admitErr == nil {
			if err := s.MarkCommandSentContext(ctx, admitted, time.Minute); err != nil {
				t.Fatal(err)
			}
			want = CommandStatusSent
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
	older, err := s.AdmitCommandDelivery(ctx, cmd, commandDeliveryLease)
	if err != nil {
		t.Fatal(err)
	}
	staleBefore := time.Minute
	requeued, ended, err := s.RecoverStaleCommandsContext(ctx, staleBefore, maxDispatchAttempts)
	if err != nil || requeued != 0 || ended != 0 {
		t.Fatalf("live lease reaped: requeued=%d ended=%d err=%v", requeued, ended, err)
	}
	if _, err = s.db.ExecContext(ctx, `UPDATE commands SET delivery_lease_until=NOW()-interval '1s' WHERE id=$1`, cmd.ID); err != nil {
		t.Fatal(err)
	}
	requeued, ended, err = s.RecoverStaleCommandsContext(ctx, staleBefore, maxDispatchAttempts)
	if err != nil || requeued != 1 || ended != 0 {
		t.Fatalf("abandoned lease not recovered: requeued=%d ended=%d err=%v", requeued, ended, err)
	}
	claimed, err := s.ClaimCommandsForDispatchContext(ctx, 1, time.Minute)
	if err != nil || len(claimed) != 1 || claimed[0].ID != cmd.ID {
		t.Fatalf("dispatcher must retry the same command: %+v, %v", claimed, err)
	}
	if _, err := s.AdmitCommandDelivery(ctx, cmd, commandDeliveryLease); !IsNotFound(err) {
		t.Fatalf("old Kafka generation admitted: %v", err)
	}
	newer, err := s.AdmitCommandDelivery(ctx, claimed[0], commandDeliveryLease)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.MarkCommandSentContext(ctx, older, time.Minute); err != nil {
		t.Fatal(err)
	}
	current, err := s.GetCommandContext(ctx, cmd.ID)
	if err != nil || current.Status == CommandStatusSent {
		t.Fatalf("older completion overwrote new admission: %+v, %v", current, err)
	}
	if err = s.MarkCommandSentContext(ctx, newer, time.Minute); err != nil {
		t.Fatal(err)
	}
	current, err = s.GetCommandContext(ctx, cmd.ID)
	if err != nil || current.Status != CommandStatusSent {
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
	if _, err = s.AdmitCommandDelivery(ctx, cmd, commandDeliveryLease); err != nil {
		t.Fatal(err)
	}
	for _, lifecycle := range []string{"disabled", "active"} {
		if err = s.UpdateFleetDevice(ctx, "t", "d", device.Update{Lifecycle: lifecycle}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = s.db.ExecContext(ctx, `UPDATE commands SET delivery_lease_until=NOW()-interval '1s' WHERE id=$1`, cmd.ID); err != nil {
		t.Fatal(err)
	}
	stale := time.Minute
	requeued, ended, err := s.RecoverStaleCommandsContext(ctx, stale, maxDispatchAttempts)
	if err != nil || requeued != 0 || ended != 0 {
		t.Fatalf("revoked admission must wait for possible ACK: requeued=%d ended=%d err=%v", requeued, ended, err)
	}
	if _, err := s.AdmitCommandDelivery(ctx, cmd, commandDeliveryLease); !IsNotFound(err) {
		t.Fatalf("revoked admission retried after activation: %v", err)
	}
	requeued, ended, err = s.RecoverStaleCommandsContext(ctx, 0, maxDispatchAttempts)
	if err != nil || requeued != 0 || ended != 1 {
		t.Fatalf("revoked admission did not expire: requeued=%d ended=%d err=%v", requeued, ended, err)
	}
	got, err := s.GetCommandContext(ctx, cmd.ID)
	if err != nil || got.Status != CommandStatusTimeout {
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
	if err = s.UpdateFleetDevice(ctx, "t", "d", device.Update{Lifecycle: "disabled"}); err != nil {
		t.Fatal(err)
	}
	retry, err := s.CreateCommandWithKey(ctx, "t", "d", "same-key", json.RawMessage(`{"value":1.00}`))
	if err != nil || retry.ID != cmd.ID || retry.Status != CommandStatusFailed {
		t.Fatalf("disabled device masked original idempotent result: %+v, %v", retry, err)
	}
	if _, err = s.CreateCommandWithKey(ctx, "t", "d", "same-key", json.RawMessage(`{"value":2}`)); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("disabled device masked idempotency conflict: %v", err)
	}
	if _, err = s.CreateCommandWithKey(ctx, "t", "d", "new-key", nil); !IsNotFound(err) {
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
	cmd, err = s.AdmitCommandDelivery(ctx, cmd, commandDeliveryLease)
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
	got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: CommandStatusAcked})
	if err != nil || got.Status != CommandStatusAcked || !got.UpdatedAt.Before(sent.DeadlineAt) {
		t.Fatalf("on-time result: %+v %v", got, err)
	}
}

func TestLateResultBeforeExpiryScan(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	for _, status := range []contracts.CommandStatus{CommandStatusAcked, CommandStatusFailed} {
		t.Run(string(status), func(t *testing.T) {
			cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
			if err != nil {
				t.Fatal(err)
			}
			cmd, err = s.AdmitCommandDelivery(ctx, cmd, commandDeliveryLease)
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
				if err != nil || got.Status != CommandStatusTimeout || got.TimeoutReason() != "ack_deadline_elapsed" || got.Result == nil || got.Result.Status != status {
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
	create := func() Command {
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
	if _, err := s.CreateCommandWithTTL(ctx, "t", "d", "expiry-test", nil, &ttl); !errors.Is(err, ErrIdempotencyConflict) {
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
	if _, err = s.AdmitCommandDelivery(ctx, claimed[0], commandDeliveryLease); !IsNotFound(err) {
		t.Fatal("admitted expired Kafka record", err)
	}
	if n, err := s.ExpireCommandsContext(ctx); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	var events int
	if err = s.db.QueryRow("SELECT count(*) FROM command_events WHERE event_type='expired' AND detail->>'reason'='dispatch_window_elapsed'").Scan(&events); err != nil || events != 2 {
		t.Fatal(events, err)
	}
	got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: CommandStatusAcked})
	if !errors.Is(err, ErrAcknowledgementConflict) {
		t.Fatal(got, err)
	}
}

func TestDispatchExpiryDoesNotShortenAckDeadline(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	cmd, err = s.AdmitCommandDelivery(ctx, cmd, commandDeliveryLease)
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
	got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: CommandStatusAcked})
	if err != nil || got.Status != CommandStatusAcked {
		t.Fatal(got, err)
	}
}

func TestCommandResultRequiresDeliveryAdmission(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	for _, status := range []contracts.CommandStatus{CommandStatusCreated, CommandStatusPublished} {
		for _, result := range []contracts.CommandStatus{CommandStatusAcked, CommandStatusFailed} {
			t.Run(string(status)+"/"+string(result), func(t *testing.T) {
				cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
				if err != nil {
					t.Fatal(err)
				}
				if status == CommandStatusPublished {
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
				if !errors.Is(err, ErrAcknowledgementConflict) || !IsPermanentAckError(err) {
					t.Fatalf("unattempted ACK must be permanent: %v", err)
				}
				var untouched bool
				if err := s.db.QueryRow(`SELECT status=$2 AND result IS NULL AND delivery_attempt=0
 AND NOT EXISTS (SELECT FROM command_ack WHERE command_id=$1)
 AND NOT EXISTS (SELECT FROM command_events WHERE command_id=$1 AND event_type NOT IN ('created','published'))
 FROM commands WHERE id=$1`, cmd.ID, status).Scan(&untouched); err != nil || !untouched {
					t.Fatalf("unattempted ACK changed command: %v", err)
				}
				admitted, err := s.AdmitCommandDelivery(ctx, cmd, commandDeliveryLease)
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
	s.AttachMetrics(NewMetrics())
	for _, sweepFirst := range []bool{true, false} {
		cmd, err := s.CreateCommandWithKey(ctx, "t", "d", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.AdmitCommandDelivery(ctx, cmd, commandDeliveryLease); err != nil {
			t.Fatal(err)
		}
		if err = s.UpdateFleetDevice(ctx, "t", "d", device.Update{Lifecycle: "disabled"}); err != nil {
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
		got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: CommandStatusAcked})
		if err != nil || got.Status != CommandStatusTimeout || got.Result == nil || got.TimeoutReason() != "delivery_unknown" {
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
		if err = s.UpdateFleetDevice(ctx, "t", "d", device.Update{Lifecycle: "active"}); err != nil {
			t.Fatal(err)
		}
	}
	w := httptest.NewRecorder()
	s.metrics.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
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
		if _, err = s.AdmitCommandDelivery(ctx, cmd, commandDeliveryLease); err != nil {
			t.Fatal(err)
		}
		if err = s.UpdateFleetDevice(ctx, "t", "d", device.Update{Lifecycle: "disabled"}); err != nil {
			t.Fatal(err)
		}
		if _, err = s.db.Exec(`UPDATE commands SET delivery_lease_until=now()-interval '5 minutes',updated_at=now()-interval '6 minutes' WHERE id=$1`, cmd.ID); err != nil {
			t.Fatal(err)
		}
		sweep := func() {
			if _, _, err := s.RecoverStaleCommandsContext(ctx, s.ackTimeout, maxDispatchAttempts); err != nil {
				t.Fatal(err)
			}
		}
		if sweepFirst {
			sweep()
		}
		got, err := s.AckCommandResultContext(ctx, cmd.ID, "t", "d", contracts.CommandResult{Status: CommandStatusAcked})
		if err != nil || got.Status != CommandStatusTimeout {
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
	if _, err = s.db.Exec(`UPDATE commands SET status='published',dispatch_attempts=1,updated_at=now()-interval '31 seconds' WHERE id=$1`, cmd.ID); err != nil {
		t.Fatal(err)
	}
	n, ended, err := s.RecoverStaleCommandsContext(ctx, s.ackTimeout, maxDispatchAttempts)
	if err != nil || n != 1 || ended != 0 {
		t.Fatal(n, ended, err)
	}
}

func TestOTANotificationRechecksLeaseAndReleaseAtCommandCreation(t *testing.T) {
	s, ctx := isolatedPostgresStore(t), t.Context()
	n := ota.Notification{Tenant: "t", Job: "job", Device: "d"}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := s.db.Exec(`INSERT INTO ota_firmware VALUES ('t','fw','meter','hw','v1','v2','{}');
 INSERT INTO ota_rollouts(tenant,id,firmware,request_hash,status,failure_limit,timeout_minutes) VALUES ('t','job','fw','hash','running',1,10);
 INSERT INTO ota_targets(tenant,job,device,batch,status,deadline,notify_after) VALUES ('t','job','d',1,'ready',now()+interval '10 minutes',now()+interval '1 minute')`)
	must(err)
	must(s.db.QueryRow("SELECT notify_after FROM ota_targets").Scan(&n.Lease))
	for _, change := range []string{
		"UPDATE ota_rollouts SET status='cancelled'",
		"UPDATE ota_rollouts SET status='running'; UPDATE ota_targets SET status='downloading'",
		"UPDATE ota_targets SET status='ready',deadline=now()",
		"UPDATE ota_targets SET deadline=now()+interval '10 minutes',notify_after=notify_after+interval '1 second'",
	} {
		_, err = s.db.Exec(change)
		must(err)
		if err = s.notifyOTA(ctx, n); err == nil {
			t.Fatal("obsolete wake-up created", change)
		}
	}
	var count int
	must(s.db.QueryRow("SELECT count(*) FROM commands").Scan(&count))
	if count != 0 {
		t.Fatal(count)
	}
	must(s.db.QueryRow("SELECT notify_after FROM ota_targets").Scan(&n.Lease))
	must(s.notifyOTA(ctx, n))
	must(s.notifyOTA(ctx, n))
	must(s.db.QueryRow("SELECT count(*) FROM commands").Scan(&count))
	if count != 1 {
		t.Fatal(count)
	}
}

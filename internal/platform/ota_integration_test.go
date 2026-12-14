package platform

import (
	"context"
	"testing"
	"time"

	"iot/internal/contracts"
	"iot/internal/ota"
	pb "iot/proto/core/v1"
)

func notificationFixture(t *testing.T) (*PostgresStore, ota.Notification) {
	t.Helper()
	s := isolatedPostgresStore(t)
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
	return s, n
}

func TestOTANotificationRechecksLeaseAndReleaseAtCommandCreation(t *testing.T) {
	s, n := notificationFixture(t)
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, change := range []string{
		"UPDATE ota_rollouts SET status='cancelled'",
		"UPDATE ota_rollouts SET status='running'; UPDATE ota_targets SET status='downloading'",
		"UPDATE ota_targets SET status='ready',deadline=now()",
		"UPDATE ota_targets SET deadline=now()+interval '10 minutes',notify_after=notify_after+interval '1 second'",
	} {
		_, err := s.db.Exec(change)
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

func TestCancelledRolloutRevokesPublishedNotification(t *testing.T) {
	s, n := notificationFixture(t)
	ctx := t.Context()
	if err := s.notifyOTA(ctx, n); err != nil {
		t.Fatal(err)
	}
	event := publishNotice(t, s)
	// Matching JSON is not a link to the rollout.
	ordinary, err := s.CreateCommandWithKey(ctx, n.Tenant, n.Device, "", event.Payload)
	if err != nil {
		t.Fatal(err)
	}
	service, err := s.OTAService("")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.ControlRollout(ctx, &pb.RolloutControl{Key: &pb.RolloutKey{Tenant: n.Tenant, Id: n.Job}, Action: "cancel", Revision: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AdmitCommandDelivery(ctx, event, commandDeliveryLease); !IsNotFound(err) {
		t.Fatal("cancelled notification admitted", err)
	}
	current, err := s.GetCommandContext(ctx, event.ID)
	if err != nil || current.Status != CommandStatusFailed {
		t.Fatal(current, err)
	}
	var reason string
	if err := s.db.QueryRow("SELECT detail->>'reason' FROM command_events WHERE command_id=$1 AND event_type='failed'", event.ID).Scan(&reason); err != nil || reason != "ota_cancelled" {
		t.Fatal(reason, err)
	}
	if _, err := s.AdmitCommandDelivery(ctx, ordinary, commandDeliveryLease); err != nil {
		t.Fatal("unrelated command revoked", err)
	}
}

func TestOTANotificationPreservesInFlightACK(t *testing.T) {
	s, n := notificationFixture(t)
	ctx := t.Context()
	if err := s.notifyOTA(ctx, n); err != nil {
		t.Fatal(err)
	}
	event := publishNotice(t, s)
	cmd, err := s.AdmitCommandDelivery(ctx, event, commandDeliveryLease)
	if err != nil {
		t.Fatal(err)
	}
	service, err := s.OTAService("")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.ControlRollout(ctx, &pb.RolloutControl{Key: &pb.RolloutKey{Tenant: n.Tenant, Id: n.Job}, Action: "cancel", Revision: 1}); err != nil {
		t.Fatal(err)
	}
	var revoked bool
	if err = s.db.QueryRow("SELECT delivery_revoked FROM commands WHERE id=$1", cmd.ID).Scan(&revoked); err != nil || !revoked {
		t.Fatal("delivery not revoked", err)
	}
	if err = s.MarkCommandSentContext(ctx, cmd, time.Minute); err != nil {
		t.Fatal(err)
	}
	got, err := s.AckCommandResultContext(ctx, cmd.ID, n.Tenant, n.Device, contracts.CommandResult{Status: CommandStatusAcked})
	if err != nil || got.Status != CommandStatusAcked {
		t.Fatal(got, err)
	}
}

func TestOTANotificationRechecksTargetAtAdmission(t *testing.T) {
	s, n := notificationFixture(t)
	ctx := t.Context()
	if err := s.notifyOTA(ctx, n); err != nil {
		t.Fatal(err)
	}
	event := publishNotice(t, s)
	for _, change := range []string{
		"UPDATE ota_rollouts SET status='paused'",
		"UPDATE ota_rollouts SET status='running'; UPDATE ota_targets SET deadline=now()",
		"UPDATE ota_targets SET deadline=now()+interval '1 minute',status='downloading'",
	} {
		if _, err := s.db.Exec(change); err != nil {
			t.Fatal(err)
		}
		if _, err := s.AdmitCommandDelivery(ctx, event, commandDeliveryLease); !IsNotFound(err) {
			t.Fatalf("stale OTA notification admitted after %s: %v", change, err)
		}
	}
}

func TestOTACancelAndNotificationAuditAreAtomic(t *testing.T) {
	s, n := notificationFixture(t)
	ctx := t.Context()
	if err := s.notifyOTA(ctx, n); err != nil {
		t.Fatal(err)
	}
	// Simulate an unavailable audit sink after updating the target.
	if _, err := s.db.Exec("ALTER TABLE command_events ADD CONSTRAINT reject_cancel CHECK(event_type <> 'failed')"); err != nil {
		t.Fatal(err)
	}
	service, err := s.OTAService("")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.ControlRollout(ctx, &pb.RolloutControl{Key: &pb.RolloutKey{Tenant: n.Tenant, Id: n.Job}, Action: "cancel", Revision: 1}); err == nil {
		t.Fatal("expected audit failure")
	}
	var unchanged bool
	err = s.db.QueryRow(`SELECT r.status='running' AND r.revision=1 AND t.status='ready' AND c.status='created' AND NOT c.delivery_revoked
        FROM ota_rollouts r JOIN ota_targets t ON (r.tenant,r.id)=(t.tenant,t.job)
        JOIN commands c ON c.id=t.notification_command_id`).Scan(&unchanged)
	if err != nil || !unchanged {
		t.Fatal("partially cancelled rollout", err)
	}
}

func TestOTAExpiryRevokesUnsentNotification(t *testing.T) {
	s, n := notificationFixture(t)
	if err := s.notifyOTA(t.Context(), n); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("UPDATE ota_targets SET deadline=now()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	service, err := s.OTAService("")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	done := make(chan struct{})
	go func() { defer close(done); service.Run(ctx) }()
	defer func() { cancel(); <-done }()
	for {
		var revoked bool
		err := s.db.QueryRowContext(ctx, `SELECT EXISTS(
            SELECT 1 FROM ota_targets t JOIN commands c ON c.id=t.notification_command_id
            JOIN command_events e ON e.command_id=c.id
            WHERE t.status='expired' AND c.status='failed' AND e.detail->>'reason'='ota_expired')`).Scan(&revoked)
		if err != nil {
			t.Fatal(err)
		}
		if revoked {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("OTA expiration did not revoke notification")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

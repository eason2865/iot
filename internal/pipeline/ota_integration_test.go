package pipeline

import (
	"context"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"iot/internal/command"
	commandapp "iot/internal/command/application"
	"iot/internal/contracts"
	"iot/internal/instrument"
	"iot/internal/ota"
	"iot/internal/ota/domain"
	pb "iot/proto/core/v1"
)

func notificationFixture(t *testing.T) (*testStore, domain.Notification) {
	t.Helper()
	s := isolatedPostgresStore(t)
	n := domain.Notification{Tenant: "t", Job: "job", Device: "d"}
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
		if err = s.NotifyOTA(ctx, n); err == nil {
			t.Fatal("obsolete wake-up created", change)
		}
	}
	var count int
	must(s.db.QueryRow("SELECT count(*) FROM commands").Scan(&count))
	if count != 0 {
		t.Fatal(count)
	}
	must(s.db.QueryRow("SELECT notify_after FROM ota_targets").Scan(&n.Lease))
	must(s.NotifyOTA(ctx, n))
	must(s.NotifyOTA(ctx, n))
	must(s.db.QueryRow("SELECT count(*) FROM commands").Scan(&count))
	if count != 1 {
		t.Fatal(count)
	}
}

func copyNotificationBody(t *testing.T, s *testStore, event command.Record) command.Record {
	t.Helper()
	stored, err := s.GetCommandContext(t.Context(), event.ID)
	if err != nil || len(stored.Payload) == 0 {
		t.Fatalf("read notification body: %v", err)
	}
	ordinary, err := s.CreateCommandWithKey(t.Context(), event.TenantID, event.DeviceID, "", stored.Payload)
	if err != nil {
		t.Fatal(err)
	}
	return ordinary
}

func TestCancelledRolloutRevokesPublishedNotification(t *testing.T) {
	s, n := notificationFixture(t)
	ctx := t.Context()
	if err := s.NotifyOTA(ctx, n); err != nil {
		t.Fatal(err)
	}
	event := publishNotice(t, s)
	// Matching JSON is not a link to the rollout.
	ordinary := copyNotificationBody(t, s, event)
	service, err := ota.New(s.OTA(), "", s.AuthenticateDeviceContext, s.NotifyOTA)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.ControlRollout(ctx, &pb.RolloutControl{Key: &pb.RolloutKey{Tenant: n.Tenant, Id: n.Job}, Action: "cancel", Revision: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AdmitCommandDelivery(ctx, event, command.DeliveryLease); !contracts.IsNotFound(err) {
		t.Fatal("cancelled notification admitted", err)
	}
	current, err := s.GetCommandContext(ctx, event.ID)
	if err != nil || current.Status != contracts.CommandStatusFailed {
		t.Fatal(current, err)
	}
	var reason string
	if err := s.db.QueryRow("SELECT detail->>'reason' FROM command_events WHERE command_id=$1 AND event_type='failed'", event.ID).Scan(&reason); err != nil || reason != "ota_cancelled" {
		t.Fatal(reason, err)
	}
	ordinary = claimNotice(t, s, ordinary.ID)
	if _, err := s.AdmitCommandDelivery(ctx, ordinary, command.DeliveryLease); err != nil {
		t.Fatal("unrelated command revoked", err)
	}
}

func TestOTANotificationPreservesInFlightACK(t *testing.T) {
	s, n := notificationFixture(t)
	ctx := t.Context()
	if err := s.NotifyOTA(ctx, n); err != nil {
		t.Fatal(err)
	}
	event := publishNotice(t, s)
	cmd, err := s.AdmitCommandDelivery(ctx, event, command.DeliveryLease)
	if err != nil {
		t.Fatal(err)
	}
	service, err := ota.New(s.OTA(), "", s.AuthenticateDeviceContext, s.NotifyOTA)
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
	got, err := s.AckCommandResultContext(ctx, cmd.ID, n.Tenant, n.Device, contracts.CommandResult{Status: contracts.CommandStatusAcked})
	if err != nil || got.Status != contracts.CommandStatusAcked {
		t.Fatal(got, err)
	}
}

func TestOTANotificationRechecksTargetAtAdmission(t *testing.T) {
	s, n := notificationFixture(t)
	ctx := t.Context()
	if err := s.NotifyOTA(ctx, n); err != nil {
		t.Fatal(err)
	}
	event := publishNotice(t, s)
	for _, change := range []string{
		"UPDATE ota_rollouts SET status='paused'",
		"UPDATE ota_rollouts SET status='running',batch=2",
		"UPDATE ota_rollouts SET batch=1; UPDATE ota_targets SET deadline=NULL",
		"UPDATE ota_targets SET deadline=now()",
		"UPDATE ota_targets SET deadline=now()+interval '1 minute',status='downloading'",
	} {
		if _, err := s.db.Exec(change); err != nil {
			t.Fatal(err)
		}
		if _, err := s.AdmitCommandDelivery(ctx, event, command.DeliveryLease); !contracts.IsNotFound(err) {
			t.Fatalf("stale OTA notification admitted after %s: %v", change, err)
		}
	}
}

func TestOTACancelAndNotificationAuditAreAtomic(t *testing.T) {
	s, n := notificationFixture(t)
	ctx := t.Context()
	if err := s.NotifyOTA(ctx, n); err != nil {
		t.Fatal(err)
	}
	// Simulate an unavailable audit sink after updating the target.
	if _, err := s.db.Exec("ALTER TABLE command_events ADD CONSTRAINT reject_cancel CHECK(event_type <> 'failed')"); err != nil {
		t.Fatal(err)
	}
	service, err := ota.New(s.OTA(), "", s.AuthenticateDeviceContext, s.NotifyOTA)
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
	if err := s.NotifyOTA(t.Context(), n); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("UPDATE ota_targets SET deadline=now()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	service, err := ota.New(s.OTA(), "", s.AuthenticateDeviceContext, s.NotifyOTA)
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

func TestOTAPauseDuringNotificationAdmission(t *testing.T) {
	t.Run("command locked before pause", func(t *testing.T) {
		checkPauseDuringAdmission(t, false)
	})
	t.Run("pause awaiting commit", func(t *testing.T) {
		checkPauseDuringAdmission(t, true)
	})
}

func checkPauseDuringAdmission(t *testing.T, pauseInProgress bool) {
	t.Helper()
	s, n := notificationFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := s.NotifyOTA(ctx, n); err != nil {
		t.Fatal(err)
	}
	event := publishNotice(t, s)
	service, err := ota.New(s.OTA(), "", s.AuthenticateDeviceContext, s.NotifyOTA)
	if err != nil {
		t.Fatal(err)
	}
	lock, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	var pid int
	if pauseInProgress {
		err = lock.QueryRowContext(ctx, "UPDATE ota_rollouts SET status='paused',revision=revision+1 WHERE tenant=$1 AND id=$2 RETURNING pg_backend_pid()", n.Tenant, n.Job).Scan(&pid)
	} else {
		err = lock.QueryRowContext(ctx, "SELECT pg_backend_pid() FROM commands WHERE id=$1 FOR UPDATE", event.ID).Scan(&pid)
	}
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := s.AdmitCommandDelivery(ctx, event, command.DeliveryLease)
		done <- err
	}()
	// Wait until PostgreSQL confirms the worker has reached the held row.
	for {
		var blocked bool
		if err := s.db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))", pid).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("worker returned before lock release: %v", err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	key := &pb.RolloutKey{Tenant: n.Tenant, Id: n.Job}
	if pauseInProgress {
		// An unrelated command for the same device must not wait for OTA.
		copyNotificationBody(t, s, event)
		ordinary := publishNotice(t, s)
		if _, err := s.AdmitCommandDelivery(ctx, ordinary, command.DeliveryLease); err != nil {
			t.Fatal(err)
		}
	} else if _, err = service.ControlRollout(ctx, &pb.RolloutControl{Key: key, Action: "pause", Revision: 1}); err != nil {
		t.Fatal(err)
	}
	if err := lock.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !contracts.IsNotFound(err) {
		t.Fatalf("paused rollout allowed notification: %v", err)
	}
	var untouched bool
	if err := s.db.QueryRowContext(ctx, "SELECT delivery_attempt=0 AND delivery_lease_until IS NULL AND notification_published_at IS NOT NULL FROM commands WHERE id=$1", event.ID).Scan(&untouched); err != nil || !untouched {
		t.Fatalf("pause consumed the pending notice: %v", err)
	}
	if _, err = service.ControlRollout(ctx, &pb.RolloutControl{Key: key, Action: "resume", Revision: 2}); err != nil {
		t.Fatal(err)
	}
	if cmd, err := s.AdmitCommandDelivery(ctx, event, command.DeliveryLease); err != nil || cmd.DeliveryAttempt != 1 {
		t.Fatalf("first admission after resume: attempt=%d err=%v", cmd.DeliveryAttempt, err)
	}
}

func TestOTAPausedNoticeResumesAfterOffsetCommit(t *testing.T) {
	for _, expired := range []bool{false, true} {
		s, n := notificationFixture(t)
		ctx := t.Context()
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		service, err := ota.New(s.OTA(), "", s.AuthenticateDeviceContext, s.NotifyOTA)
		must(err)
		must(s.NotifyOTA(ctx, n))
		event := publishNotice(t, s)
		key := &pb.RolloutKey{Tenant: n.Tenant, Id: n.Job}
		_, err = service.ControlRollout(ctx, &pb.RolloutControl{Key: key, Action: "pause", Revision: 1})
		must(err)
		if _, err = s.AdmitCommandDelivery(ctx, event, command.DeliveryLease); !contracts.IsNotFound(err) {
			t.Fatal(err)
		}
		for i := 0; i <= command.MaxDispatchAttempts; i++ {
			_, err = s.db.Exec("UPDATE commands SET notification_published_at=now()-interval '1 minute'")
			must(err)
			_, _, err = s.RecoverStaleCommandsContext(ctx, time.Minute, command.MaxDispatchAttempts)
			must(err)
			claimed, err := s.ClaimCommandsForDispatchContext(ctx, 1, time.Minute)
			must(err)
			if len(claimed) > 0 {
				t.Fatal("paused notice consumed attempt", claimed)
			}
		}
		if expired {
			_, err = s.db.Exec("UPDATE commands SET expires_at=now()-interval '1 second'")
			must(err)
			_, err = s.ExpireCommandsContext(ctx)
			must(err)
		}
		_, err = service.ControlRollout(ctx, &pb.RolloutControl{Key: key, Action: "resume", Revision: 2})
		must(err)
		if expired {
			must(s.db.QueryRow("UPDATE ota_targets SET notify_after=now()+interval '1 minute' WHERE notification_command_id IS NULL AND notify_after<=now() RETURNING notify_after").Scan(&n.Lease))
			must(s.NotifyOTA(ctx, n))
		}
		fresh := publishNotice(t, s)
		if (fresh.ID == event.ID) == expired || (!expired && fresh.DispatchAttempts != 2) {
			t.Fatal(fresh)
		}
		_, err = s.AdmitCommandDelivery(ctx, fresh, command.DeliveryLease)
		must(err)
		if _, err = s.AdmitCommandDelivery(ctx, event, command.DeliveryLease); !contracts.IsNotFound(err) {
			t.Fatal("old notice admitted twice", err)
		}
	}
}

func TestOTAResumePublishesNewKafkaOffset(t *testing.T) {
	s, n := notificationFixture(t)
	brokers, topic := regressionKafkaTopic(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	service, err := ota.New(s.OTA(), "", s.AuthenticateDeviceContext, s.NotifyOTA)
	must(err)
	publisher := &KafkaPublisher{commandWriter: NewBusinessKafkaWriter(brokers, topic)}
	publisher.ready.Store(true)
	defer publisher.Close()
	dispatcher := commandapp.NewDispatcher(s, publisher, time.Minute)
	cfg := kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: topic, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 2 << 20}
	reader := kafka.NewReader(cfg)
	defer reader.Close()
	worker := &Worker{store: s, commandReader: reader, mqtt: commandTraceMQTT{}, downlink: testDownlink(commandTraceMQTT{}), ackTimeout: time.Minute, metrics: instrument.NewMetrics()}
	worker.readiness.confirm(worker.readiness.reset())
	consume := func() int64 {
		t.Helper()
		msg, err := reader.FetchMessage(ctx)
		must(err)
		must(worker.handleCommand(ctx, msg))
		lag, err := consumerLag(ctx, &kafka.Client{Addr: kafka.TCP(brokers...)}, cfg)
		must(err)
		if lag != 0 {
			t.Fatal("uncommitted notices", lag)
		}
		return msg.Offset
	}
	key := &pb.RolloutKey{Tenant: n.Tenant, Id: n.Job}
	must(s.NotifyOTA(ctx, n))
	dispatcher.DispatchPending(ctx)
	_, err = service.ControlRollout(ctx, &pb.RolloutControl{Key: key, Action: "pause", Revision: 1})
	must(err)
	first := consume()
	_, err = service.ControlRollout(ctx, &pb.RolloutControl{Key: key, Action: "resume", Revision: 2})
	must(err)
	dispatcher.DispatchPending(ctx)
	if consume() <= first {
		t.Fatal("no fresh offset")
	}
	var ok bool
	must(s.db.QueryRowContext(ctx, `SELECT status='sent' AND dispatch_attempts=2 AND delivery_attempt=1 FROM commands`).Scan(&ok))
	if !ok {
		t.Fatal("expected exactly one delivery after resume")
	}
}

func TestOTAPublishDeadlineBoundedByTarget(t *testing.T) {
	s, n := notificationFixture(t)
	ctx := t.Context()
	if err := s.NotifyOTA(ctx, n); err != nil {
		t.Fatal(err)
	}
	event := publishNotice(t, s)
	before := time.Now()
	if _, err := s.db.Exec("UPDATE ota_targets SET deadline=clock_timestamp()+interval '10 seconds'"); err != nil {
		t.Fatal(err)
	}
	cmd, err := s.AdmitCommandDelivery(ctx, event, command.DeliveryLease)
	if err != nil {
		t.Fatal(err)
	}
	if !cmd.PublishUntil.After(before) || cmd.PublishUntil.After(time.Now().Add(10*time.Second)) {
		t.Fatalf("notification has %v of publish budget", time.Until(cmd.PublishUntil))
	}
}

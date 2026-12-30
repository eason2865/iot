package postgres

import (
	"context"
	"database/sql"
	"time"

	"iot/internal/command"
)

// ReserveDelivery runs after the device and any OTA target are locked.
// One admission consumes all notices issued since the previous delivery.
func ReserveDelivery(ctx context.Context, tx *sql.Tx, event command.Notice, lease time.Duration, cutoff *time.Time) (command.Record, error) {
	const admissionSQL = `$4>delivery_dispatch AND $4<=dispatch_attempts
 AND delivery_lease_until IS NULL AND NOT delivery_revoked AND delivery_attempt < $6`
	started := time.Now()
	row := tx.QueryRowContext(ctx, `WITH locked AS MATERIALIZED (
 SELECT id,expires_at FROM commands WHERE id=$1 AND tenant_id=$2 AND device_id=$3 FOR UPDATE
 ), `+observeLockedSQL+`
 UPDATE commands c SET delivery_dispatch=dispatch_attempts,`+clearDispatchSQL+`,
 delivery_attempt=delivery_attempt+1,delivery_admitted_at=o.observed_at,
 delivery_lease_until=o.observed_at+$5::interval,updated_at=o.observed_at
 FROM observed o WHERE c.id=o.id AND o.expires_at>o.observed_at AND
 `+admissionSQL+`
 AND `+sourceSQL(command.Deliver.Rule())+`
 AND ($7::timestamptz IS NULL OR $7>o.observed_at)
 RETURNING `+columns+`,delivery_attempt,delivery_lease_until`,
		event.ID, event.TenantID, event.DeviceID, event.DispatchAttempts, lease.String(), command.MaxDispatchAttempts, cutoff)
	var until time.Time
	var attempt int
	cmd, err := scanCommandRow(row, &attempt, &until)
	if err != nil {
		return command.Record{}, err
	}
	cmd.DeliveryAttempt, cmd.DeliveryUntil = attempt, command.LocalDeadline(started, cmd.UpdatedAt, until)
	publishBy := cmd.ExpiresAt
	if cutoff != nil && cutoff.Before(publishBy) {
		publishBy = *cutoff
	}
	cmd.PublishUntil = command.LocalDeadline(started, cmd.UpdatedAt, publishBy)
	return cmd, nil
}

// Both publication outcomes must still belong to the same active owner.
// A worker can consume the notice before the publisher has recorded success.
func publicationOwnerSQL() string {
	return `WITH locked AS MATERIALIZED (
 SELECT id,dispatch_lease_until,expires_at FROM commands
 WHERE id=$1 AND dispatch_attempts=$2 AND delivery_lease_until IS NULL
 AND NOT delivery_revoked AND ` + sourceSQL(command.Publish.Rule()) + ` FOR UPDATE
 ), ` + observeLockedSQL + `, owner AS (
 SELECT id,observed_at FROM observed WHERE dispatch_lease_until>observed_at AND expires_at>observed_at
 )`
}

func Published(ctx context.Context, db *sql.DB, id string, attempt int) error {
	rule := command.Publish.Rule()
	_, err := db.ExecContext(ctx, publicationOwnerSQL()+`, changed AS (
 UPDATE commands c SET status=$3,notification_published_at=o.observed_at,dispatch_lease_until=NULL,updated_at=o.observed_at
 FROM owner o WHERE c.id=o.id RETURNING c.id,c.updated_at)
 INSERT INTO command_events(command_id,event_type,created_at) SELECT id,$4,updated_at FROM changed`, id, attempt, rule.To, rule.Event)
	return err
}

func Reschedule(ctx context.Context, db *sql.DB, id string, attempt int, retryAfter time.Duration) error {
	_, err := db.ExecContext(ctx, publicationOwnerSQL()+`
 UPDATE commands c SET dispatch_lease_until=NULL,next_dispatch_at=o.observed_at+$3::interval,
 updated_at=o.observed_at FROM owner o WHERE c.id=o.id`, id, attempt, retryAfter.String())
	return err
}

// Materializing the lock first ensures time waiting on another transaction
// counts towards expiry. All decisions for this row use the same instant.
const observeLockedSQL = `observed AS MATERIALIZED (
 SELECT locked.*,clock_timestamp() AS observed_at FROM locked
 )`

// Delivered starts the ACK window only if the matching attempt can still
// finish. A late PUBACK and the sweeper must produce the same single timeout.
func (s Transitions) Delivered(ctx context.Context, id string, attempt int, ackTimeout, grace time.Duration) error {
	deliver, timeout := command.Deliver.Rule(), command.AbandonDelivery.Rule()
	reason := command.AbandonDelivery.Reason()
	var parent string
	var since, at time.Time
	err := s.DB.QueryRowContext(ctx, `WITH locked AS MATERIALIZED (
 SELECT id,status,delivery_lease_until,expires_at,updated_at,delivery_attempt,delivery_admitted_at,
        delivery_revoked,notification_published_at,dispatch_attempts,delivery_dispatch,dispatch_lease_until
 FROM commands WHERE id=$1 AND delivery_attempt=$2 AND delivery_attempt>0
 AND delivery_lease_until IS NOT NULL AND `+sourceSQL(deliver)+` FOR UPDATE
 ), `+observeLockedSQL+`, decision AS (
 SELECT id,updated_at,observed_at,(`+elapsedSQL+` OR `+abandonedSQL+`) AS late FROM observed
 ), changed AS (
 UPDATE commands c SET status=CASE WHEN d.late THEN $6 ELSE $7 END,
 deadline_at=CASE WHEN NOT d.late THEN d.observed_at+$3::interval END,
 updated_at=d.observed_at,`+clearWorkSQL+`
 FROM decision d WHERE c.id=d.id RETURNING c.id,c.trace_parent,d.updated_at,d.observed_at,d.late
 ), audit AS (
 INSERT INTO command_events(command_id,event_type,detail,created_at)
 SELECT id,CASE WHEN late THEN $8 ELSE $9 END,
 CASE WHEN late THEN jsonb_build_object('reason',$10::text) ELSE '{}'::jsonb END,observed_at FROM changed
 ) SELECT trace_parent,updated_at,observed_at FROM changed WHERE late`,
		id, attempt, ackTimeout.String(), grace.String(), command.MaxDispatchAttempts, timeout.To, deliver.To, timeout.Event, deliver.Event, reason).Scan(&parent, &since, &at)
	if err == sql.ErrNoRows {
		return nil
	}
	if err == nil && s.Observe != nil {
		s.Observe(ctx, timeout.Event, reason, id, parent, since, at)
	}
	return err
}

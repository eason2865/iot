package postgres

import (
	"context"
	"database/sql"
	"strconv"
	"time"

	"iot/internal/command"
)

// ReserveDelivery runs after the device and any OTA target are locked.
// One admission consumes all notices issued since the previous delivery.
func ReserveDelivery(ctx context.Context, tx *sql.Tx, event command.Notice, lease time.Duration, cutoff *time.Time) (command.Record, error) {
	const admissionSQL = `$4>delivery_dispatch AND $4<=dispatch_attempts
 AND delivery_lease_until IS NULL AND NOT delivery_revoked AND delivery_attempt < $6`
	started := time.Now()
	row := tx.QueryRowContext(ctx, `WITH locked AS MATERIALIZED (SELECT id,expires_at FROM commands WHERE id=$1 AND tenant_id=$2 AND device_id=$3 FOR UPDATE)
 UPDATE commands c SET delivery_dispatch=dispatch_attempts,notification_pending=false,dispatch_lease_until=NULL,
 delivery_attempt=delivery_attempt+1,delivery_lease_until=clock_timestamp()+$5::interval,updated_at=clock_timestamp()
 WHERE id=(SELECT id FROM locked WHERE expires_at > clock_timestamp()) AND
 `+admissionSQL+`
 AND `+sourceSQL(command.Deliver.Rule())+`
 AND ($7::timestamptz IS NULL OR $7>clock_timestamp())
 RETURNING `+Columns+`,delivery_attempt,delivery_lease_until`,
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
const publicationOwner = `id=$1 AND dispatch_attempts=$2 AND delivery_lease_until IS NULL
 AND NOT delivery_revoked AND dispatch_lease_until>clock_timestamp() AND expires_at>clock_timestamp()`

func Published(ctx context.Context, db *sql.DB, id string, attempt int) error {
	return transition(ctx, db, command.Publish, `notification_pending=true, dispatch_lease_until=NULL, updated_at=NOW()`, publicationOwner, id, attempt)
}

func Reschedule(ctx context.Context, db *sql.DB, id string, attempt int, retryAfter time.Duration) error {
	_, err := db.ExecContext(ctx, `UPDATE commands SET dispatch_lease_until=NULL,
 next_dispatch_at=NOW()+$3::interval, updated_at=NOW() WHERE `+sourceSQL(command.Publish.Rule())+` AND `+publicationOwner, id, attempt, retryAfter.String())
	return err
}

// Delivered starts the ACK window only after the broker confirms the downlink.
func Delivered(ctx context.Context, db *sql.DB, id string, attempt int, ackTimeout time.Duration) error {
	return transition(ctx, db, command.Deliver, `deadline_at=statement_timestamp()+$3::interval,updated_at=statement_timestamp(),delivery_lease_until=NULL`,
		`id=$1 AND delivery_attempt=$2 AND delivery_attempt>0 AND delivery_lease_until IS NOT NULL`, id, attempt, ackTimeout.String())
}

func transition(ctx context.Context, db *sql.DB, transition command.Transition, assignment, predicate string, args ...any) error {
	rule := transition.Rule()
	args = append(args, rule.To, rule.Event)
	_, err := db.ExecContext(ctx, `WITH changed AS (
 UPDATE commands SET status=$`+strconv.Itoa(len(args)-1)+`,`+assignment+`
 WHERE `+sourceSQL(rule)+` AND `+predicate+` RETURNING id)
 INSERT INTO command_events (command_id,event_type) SELECT id, $`+strconv.Itoa(len(args))+` FROM changed`, args...)
	return err
}

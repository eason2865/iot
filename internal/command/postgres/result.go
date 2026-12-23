package postgres

import (
	"context"
	"database/sql"
	"time"

	"iot/internal/command"
	"iot/internal/contracts"
)

type LockedResult struct {
	Record      command.Record
	Observation command.Observation
	SameResult  bool
}

// LockResult and the sweeper use the same database clock and abandonment
// predicate. Keep the row locked until the decision and its events commit.
func LockResult(ctx context.Context, tx *sql.Tx, id, tenant string, encoded []byte, grace time.Duration) (LockedResult, error) {
	row := tx.QueryRowContext(ctx, `SELECT `+Columns+`,
 statement_timestamp(),delivery_lease_until,delivery_attempt,COALESCE(result=$2::jsonb,false),`+abandonedSQL+`
 FROM commands c WHERE id=$1 AND tenant_id=$3 FOR UPDATE`, id, encoded, tenant, grace.String(), command.MaxDispatchAttempts)
	var locked LockedResult
	var lease sql.NullTime
	o := &locked.Observation
	rec, err := scanCommandRow(row, &o.ObservedAt, &lease, &o.Attempts, &locked.SameResult, &o.Abandoned)
	locked.Record = rec
	o.Status, o.ExpiresAt, o.LeaseUntil, o.DeadlineAt = rec.Status, rec.ExpiresAt, lease.Time, rec.DeadlineAt
	return locked, err
}

// RecordResult persists only a first result. In a late arrival, the platform
// timeout must be recorded before the device result, in the same transaction.
func RecordResult(ctx context.Context, tx *sql.Tx, id string, d command.Decision, status contracts.CommandStatus, encoded []byte, at time.Time) error {
	if d.Before != "" {
		if _, err := tx.ExecContext(ctx, `INSERT INTO command_events(command_id,event_type,detail)
 VALUES ($1,$2,jsonb_build_object('reason',$3::text))`, id, d.Before, d.Reason); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `WITH changed AS (
 UPDATE commands SET status=$1,updated_at=$2,result=$4::jsonb,
 delivery_lease_until=NULL, dispatch_lease_until=NULL WHERE id=$3 RETURNING id,tenant_id,device_id
 ) INSERT INTO command_ack(command_id,tenant_id,device_id,ack_status,ack_payload,created_at)
 SELECT id,tenant_id,device_id,$5,$4::jsonb,$2 FROM changed`, d.Status, at, id, encoded, status); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO command_events(command_id,event_type,detail) VALUES($1,$2,$3::jsonb)`, id, d.Event, encoded)
	return err
}

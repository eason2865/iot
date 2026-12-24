package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"iot/internal/command"
	"iot/internal/contracts"
)

// Results lives for one ACK transaction. Keep the pre-transition projection
// for trace correlation and reuse the exact JSON used for equality.
type Results struct {
	Context    context.Context
	Tx         *sql.Tx
	Grace      time.Duration
	Previous   command.Record
	ObservedAt time.Time
	encoded    []byte
}

// LockResult and the sweeper use the same database clock and abandonment predicate.
func (r *Results) LockResult(id, tenant string, result contracts.CommandResult) (command.Command, bool, error) {
	encoded, err := json.Marshal(result)
	if err != nil {
		return command.Command{}, false, err
	}
	row := r.Tx.QueryRowContext(r.Context, `SELECT `+Columns+`,
 statement_timestamp(),delivery_lease_until,delivery_attempt,COALESCE(result=$2::jsonb,false),`+abandonedSQL+`
 FROM commands c WHERE id=$1 AND tenant_id=$3 FOR UPDATE`, id, encoded, tenant, r.Grace.String(), command.MaxDispatchAttempts)
	var lease sql.NullTime
	var o command.Observation
	var same bool
	rec, err := scanCommandRow(row, &o.ObservedAt, &lease, &o.Attempts, &same, &o.Abandoned)
	if err == sql.ErrNoRows {
		return command.Command{}, false, fmt.Errorf("command %w", contracts.ErrNotFound)
	}
	if err != nil {
		return command.Command{}, false, err
	}
	o.LeaseUntil = lease.Time
	r.encoded, r.Previous, r.ObservedAt = encoded, rec, o.ObservedAt
	return command.Restore(rec, o), same, nil
}

// SaveResult persists only a first result. In a late arrival, the platform
// timeout must be recorded before the device result, in the same transaction.
func (r *Results) SaveResult(record command.Record, d command.Decision) error {
	ctx, tx, id := r.Context, r.Tx, record.ID
	status, encoded, at := record.Result.Status, r.encoded, r.ObservedAt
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

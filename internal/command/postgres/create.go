package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/google/uuid"

	"iot/internal/command"
	"iot/internal/command/application"
	commandtrace "iot/internal/command/observe"
	"iot/internal/contracts"
)

type Creation struct {
	Context context.Context
	Tx      *sql.Tx
}

func (t Creation) Normalize(payload []byte) ([]byte, error) {
	var normalized []byte
	err := t.Tx.QueryRowContext(t.Context, `SELECT $1::jsonb`, payload).Scan(&normalized)
	return normalized, err
}

func (t Creation) Find(r command.Creation) (command.Record, bool, error) {
	record, matched, err := findRequest(t.Context, t.Tx, r.TenantID, r.DeviceID, r.Key, r.Payload, r.TTLSeconds())
	if errors.Is(err, sql.ErrNoRows) {
		err = contracts.ErrNotFound
	}
	return record, matched, err
}

func (t Creation) Insert(request command.Creation) (command.Record, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return command.Record{}, err
	}
	cmd := request.Initial(id.String())
	// The created event must follow the insert winner, including concurrent
	// retries. Return both from a single database round trip.
	err = t.Tx.QueryRowContext(t.Context, `WITH inserted AS (
 INSERT INTO commands (id,tenant_id,device_id,status,payload,next_dispatch_at,created_at,updated_at,idempotency_key,trace_parent,expires_at)
 VALUES ($1,$2,$3,$4,$5,statement_timestamp(),statement_timestamp(),statement_timestamp(),NULLIF($7,''),$8,statement_timestamp()+make_interval(secs=>$6::int))
 ON CONFLICT (tenant_id,idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING id,created_at,updated_at,expires_at
 ), logged AS (
 INSERT INTO command_events (command_id,event_type,created_at) SELECT id,'created',created_at FROM inserted
 )
 SELECT created_at,updated_at,expires_at FROM inserted`, cmd.ID, cmd.TenantID, cmd.DeviceID, cmd.Status, []byte(cmd.Payload), request.TTLSeconds(), request.Key, commandtrace.Parent(t.Context)).Scan(&cmd.CreatedAt, &cmd.UpdatedAt, &cmd.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return command.Record{}, application.ErrConcurrentInsert
	}
	if err != nil {
		return command.Record{}, err
	}
	return cmd, nil
}

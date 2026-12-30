package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"iot/internal/command"
)

const columns = `c.id,c.tenant_id,c.device_id,c.status,c.payload,c.created_at,c.updated_at,c.dispatch_attempts,c.deadline_at,c.result,c.trace_parent,c.expires_at`

func scanCommandRow(rows interface{ Scan(...any) error }, extra ...any) (command.Record, error) {
	var cmd command.Record
	var payload []byte
	var deadline sql.NullTime
	var result []byte
	fields := []any{&cmd.ID, &cmd.TenantID, &cmd.DeviceID, &cmd.Status, &payload, &cmd.CreatedAt, &cmd.UpdatedAt, &cmd.DispatchAttempts, &deadline, &result, &cmd.TraceParent, &cmd.ExpiresAt}
	if err := rows.Scan(append(fields, extra...)...); err != nil {
		return command.Record{}, err
	}
	cmd.Payload = json.RawMessage(payload)
	if len(result) > 0 {
		if err := json.Unmarshal(result, &cmd.Result); err != nil {
			return command.Record{}, err
		}
	}
	if deadline.Valid {
		cmd.DeadlineAt = deadline.Time
	}
	return cmd, nil
}

func Get(ctx context.Context, db *sql.DB, id string) (command.Record, error) {
	return scanCommandRow(db.QueryRowContext(ctx, `SELECT `+columns+` FROM commands c WHERE id=$1`, id))
}

func GetByKey(ctx context.Context, db *sql.DB, tenant, device, key string) (command.Record, error) {
	return scanCommandRow(db.QueryRowContext(ctx, `SELECT `+columns+` FROM commands c WHERE tenant_id=$1 AND device_id=$2 AND idempotency_key=$3`, tenant, device, key))
}

func findRequest(ctx context.Context, tx *sql.Tx, tenant, device, key string, payload []byte, ttl int32) (command.Record, bool, error) {
	var matched bool
	row := tx.QueryRowContext(ctx, `SELECT `+columns+`,
 (device_id=$3 AND payload=$4::jsonb AND expires_at-created_at=make_interval(secs=>$5::int)) FROM commands c WHERE tenant_id=$1 AND idempotency_key=$2`, tenant, key, device, payload, ttl)
	cmd, err := scanCommandRow(row, &matched)
	return cmd, matched, err
}

type Filter struct {
	TenantID, DeviceID, Status, AfterID string
	Ascending                           bool
	After, From, To                     *time.Time
	Limit                               int
}
type Rows struct{ *sql.Rows }

func (r Rows) Record() (command.Record, error) { return scanCommandRow(r.Rows) }
func List(ctx context.Context, db *sql.DB, page Filter) (Rows, error) {
	direction, operator := "DESC", "<"
	if page.Ascending {
		direction, operator = "ASC", ">"
	}
	rows, err := db.QueryContext(ctx, fmt.Sprintf(`SELECT `+columns+`
 FROM commands c WHERE tenant_id=$1 AND ($2::timestamptz IS NULL OR (created_at,id) %s ($2,$3))
 AND ($4='' OR device_id=$4) AND ($5='' OR status=$5)
 AND ($6::timestamptz IS NULL OR created_at >= $6) AND ($7::timestamptz IS NULL OR created_at < $7)
 ORDER BY created_at %s,id %s LIMIT $8`, operator, direction, direction), page.TenantID, page.After, page.AfterID, page.DeviceID, page.Status, page.From, page.To, page.Limit)

	return Rows{rows}, err
}

// Dispatch returns only notice fields, trace context and publication timing.
// The worker fetches the authoritative payload when it admits the notice.
const DispatchColumns = `c.id,c.tenant_id,c.device_id,c.dispatch_attempts,c.trace_parent,c.created_at,c.updated_at,c.expires_at`

func Dispatched(rows *sql.Rows, started time.Time) ([]command.Record, error) {
	var out []command.Record
	for rows.Next() {
		var cmd command.Record
		if err := rows.Scan(&cmd.ID, &cmd.TenantID, &cmd.DeviceID, &cmd.DispatchAttempts, &cmd.TraceParent, &cmd.CreatedAt, &cmd.UpdatedAt, &cmd.ExpiresAt); err != nil {
			return nil, err
		}
		cmd.PublishUntil = command.LocalDeadline(started, cmd.UpdatedAt, cmd.ExpiresAt)
		out = append(out, cmd)
	}
	return out, rows.Err()
}

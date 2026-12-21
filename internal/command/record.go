package command

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"iot/internal/contracts"
)

func (c Record) Notice() Notice {
	return Notice{ID: c.ID, TenantID: c.TenantID, DeviceID: c.DeviceID, DispatchAttempts: c.DispatchAttempts}
}

func (c Record) TimeoutReason() string {
	return TimeoutReason(c.Status, c.DeadlineAt)
}

type Record struct {
	TraceParent      string                   `json:"-"` // Durable server context, excluded from wire formats.
	DeliveryAttempt  int                      `json:"-"` // Local token for the worker that admitted the MQTT publish.
	PublishUntil     time.Time                `json:"-"` // Local monotonic deadline derived from the database dispatch window.
	DeliveryUntil    time.Time                `json:"-"` // The worker must start publishing before this lease expires.
	ID               string                   `json:"id"`
	TenantID         string                   `json:"tenantId"`
	DeviceID         string                   `json:"deviceId"`
	Status           contracts.CommandStatus  `json:"status"`
	Payload          json.RawMessage          `json:"payload"`
	CreatedAt        time.Time                `json:"createdAt"`
	ExpiresAt        time.Time                `json:"expiresAt"`
	UpdatedAt        time.Time                `json:"updatedAt"`
	DispatchAttempts int                      `json:"dispatchAttempts"`
	DeadlineAt       time.Time                `json:"deadlineAt,omitempty"`
	Result           *contracts.CommandResult `json:"result,omitempty"`
}

const Columns = `c.id,c.tenant_id,c.device_id,c.status,c.payload,c.created_at,c.updated_at,c.dispatch_attempts,c.deadline_at,c.result,c.trace_parent,c.expires_at`

func scanCommandRow(rows interface{ Scan(...any) error }, extra ...any) (Record, error) {
	var cmd Record
	var payload []byte
	var deadline sql.NullTime
	var result []byte
	fields := []any{&cmd.ID, &cmd.TenantID, &cmd.DeviceID, &cmd.Status, &payload, &cmd.CreatedAt, &cmd.UpdatedAt, &cmd.DispatchAttempts, &deadline, &result, &cmd.TraceParent, &cmd.ExpiresAt}
	if err := rows.Scan(append(fields, extra...)...); err != nil {
		return Record{}, err
	}
	cmd.Payload = json.RawMessage(payload)
	if len(result) > 0 {
		if err := json.Unmarshal(result, &cmd.Result); err != nil {
			return Record{}, err
		}
	}
	if deadline.Valid {
		cmd.DeadlineAt = deadline.Time
	}
	return cmd, nil
}

func Get(ctx context.Context, db *sql.DB, id string) (Record, error) {
	return scanCommandRow(db.QueryRowContext(ctx, `SELECT `+Columns+` FROM commands c WHERE id=$1`, id))
}

func GetByKey(ctx context.Context, db *sql.DB, tenant, device, key string) (Record, error) {
	return scanCommandRow(db.QueryRowContext(ctx, `SELECT `+Columns+` FROM commands c WHERE tenant_id=$1 AND device_id=$2 AND idempotency_key=$3`, tenant, device, key))
}

func FindRequest(ctx context.Context, tx *sql.Tx, tenant, device, key string, payload []byte, ttl int32) (Record, bool, error) {
	var matched bool
	row := tx.QueryRowContext(ctx, `SELECT `+Columns+`,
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

func (r Rows) Record() (Record, error) { return scanCommandRow(r.Rows) }
func List(ctx context.Context, db *sql.DB, page Filter) (Rows, error) {
	direction, operator := "DESC", "<"
	if page.Ascending {
		direction, operator = "ASC", ">"
	}
	rows, err := db.QueryContext(ctx, fmt.Sprintf(`SELECT `+Columns+`
 FROM commands c WHERE tenant_id=$1 AND ($2::timestamptz IS NULL OR (created_at,id) %s ($2,$3))
 AND ($4='' OR device_id=$4) AND ($5='' OR status=$5)
 AND ($6::timestamptz IS NULL OR created_at >= $6) AND ($7::timestamptz IS NULL OR created_at < $7)
 ORDER BY created_at %s,id %s LIMIT $8`, operator, direction, direction), page.TenantID, page.After, page.AfterID, page.DeviceID, page.Status, page.From, page.To, page.Limit)

	return Rows{rows}, err
}

func Dispatched(rows *sql.Rows, started time.Time) ([]Record, error) {
	var out []Record
	for rows.Next() {
		cmd, err := scanCommandRow(rows)
		if err != nil {
			return nil, err
		}
		cmd.PublishUntil = LocalDeadline(started, cmd.UpdatedAt, cmd.ExpiresAt)
		out = append(out, cmd)
	}
	return out, rows.Err()
}

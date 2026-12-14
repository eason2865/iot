package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"iot/internal/contracts"
)

// CreateCommandWithKey atomically reuses a tenant-scoped request key. A changed
// device, payload or TTL conflicts instead of executing a second device action.
func (s *PostgresStore) CreateCommandWithKey(ctx context.Context, tenantID, deviceID, key string, payload json.RawMessage) (Command, error) {
	return s.CreateCommandWithTTL(ctx, tenantID, deviceID, key, payload, nil)
}

// CreateCommandWithTTL fixes the dispatch window at creation, including on retries.
func (s *PostgresStore) CreateCommandWithTTL(ctx context.Context, tenantID, deviceID, key string, payload json.RawMessage, ttlSeconds *int32) (created Command, retErr error) {
	ttl := int32(300)
	if ttlSeconds != nil {
		ttl = *ttlSeconds
	}
	if ttl < 1 || ttl > 86400 {
		return Command{}, fmt.Errorf("%w: ttlSeconds must be 1..86400", contracts.ErrInvalidPayload)
	}
	ctx, span := startCommandSpan(ctx, "command.create", "", trace.SpanKindInternal)
	defer func() {
		if created.ID != "" {
			span.SetAttributes(attribute.String("iot.command.id", created.ID))
		}
		endCommandSpan(span, retErr)
	}()
	if err := ValidateCommandInput(tenantID, deviceID, payload); err != nil {
		return Command{}, err
	}
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	if err := contracts.ValidateIdempotencyKey(key); err != nil {
		return Command{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Command{}, err
	}
	defer tx.Rollback()
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	// PostgreSQL expands numeric exponents in JSONB. Check that exact stored
	// representation before accepting a command the dispatcher cannot deliver.
	var normalized []byte
	if err := tx.QueryRowContext(ctx, `SELECT $1::jsonb`, []byte(payload)).Scan(&normalized); err != nil {
		return Command{}, err
	}
	if err := ValidateCommandInput(tenantID, deviceID, normalized); err != nil {
		return Command{}, err
	}
	payload = normalized
	if key != "" {
		if existing, err := findIdempotentCommand(ctx, tx, tenantID, deviceID, key, payload, ttl); !errors.Is(err, sql.ErrNoRows) {
			return existing, err
		}
	}
	if err := requireDownlink(ctx, tx, tenantID, deviceID); err != nil {
		// An identical request may have committed before the device was disabled
		// while this transaction waited for its row lock. Replay that result.
		if key != "" && (IsNotFound(err) || errors.Is(err, ErrReadOnlyProtocol)) {
			if existing, lookupErr := findIdempotentCommand(ctx, tx, tenantID, deviceID, key, payload, ttl); !errors.Is(lookupErr, sql.ErrNoRows) {
				return existing, lookupErr
			}
		}
		return Command{}, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return Command{}, err
	}
	cmd := Command{ID: id.String(), TenantID: tenantID, DeviceID: deviceID, Status: contracts.CommandStatusCreated, Payload: payload}
	var storedID string
	err = tx.QueryRowContext(ctx, `INSERT INTO commands (id,tenant_id,device_id,status,payload,next_dispatch_at,created_at,updated_at,idempotency_key,trace_parent,expires_at)
 VALUES ($1,$2,$3,$4,$5,statement_timestamp(),statement_timestamp(),statement_timestamp(),NULLIF($7,''),$8,statement_timestamp()+make_interval(secs=>$6::int))
 ON CONFLICT (tenant_id,idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING id,created_at,updated_at,expires_at`, cmd.ID, tenantID, deviceID, cmd.Status, []byte(payload), ttl, key, commandTraceParent(ctx)).Scan(&storedID, &cmd.CreatedAt, &cmd.UpdatedAt, &cmd.ExpiresAt)
	if err == sql.ErrNoRows {
		return findIdempotentCommand(ctx, tx, tenantID, deviceID, key, payload, ttl)
	} else if err != nil {
		return Command{}, err
	} else if _, err = tx.ExecContext(ctx, `INSERT INTO command_events (command_id,event_type) VALUES ($1,'created')`, cmd.ID); err != nil {
		return Command{}, err
	}
	if err = tx.Commit(); err != nil {
		return Command{}, err
	}
	return cmd, nil
}

func findIdempotentCommand(ctx context.Context, tx *sql.Tx, tenant, device, key string, payload []byte, ttl int32) (Command, error) {
	var matched bool
	row := tx.QueryRowContext(ctx, `SELECT id,tenant_id,device_id,status,payload,created_at,updated_at,dispatch_attempts,deadline_at,result,trace_parent,expires_at,
 (device_id=$3 AND payload=$4::jsonb AND expires_at-created_at=make_interval(secs=>$5::int)) FROM commands WHERE tenant_id=$1 AND idempotency_key=$2`, tenant, key, device, payload, ttl)
	command, err := scanCommandRow(row, &matched)
	if err == nil && !matched {
		return Command{}, ErrIdempotencyConflict
	}
	return command, err
}

func (s *PostgresStore) AckCommandResultContext(ctx context.Context, id, tenantID, deviceID string, input contracts.CommandResult) (acked Command, retErr error) {
	receivedAt := time.Now()
	if err := contracts.ValidateDeviceIdentity(tenantID, deviceID); err != nil {
		return Command{}, err
	}
	if err := contracts.ValidateCommandID(id); err != nil {
		return Command{}, err
	}
	normalized, err := contracts.NormalizeCommandResult(input)
	if err != nil {
		return Command{}, err
	}
	encoded, err := json.Marshal(normalized)
	if err != nil {
		return Command{}, err
	}
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Command{}, err
	}
	defer tx.Rollback()
	var observedAt time.Time
	var dispatchExpired bool
	var attempts int
	cmd, err := scanCommandRow(tx.QueryRowContext(ctx, `SELECT id, tenant_id, device_id, status, payload, created_at, updated_at, dispatch_attempts, deadline_at, result, trace_parent, expires_at, statement_timestamp(),
 expires_at<=statement_timestamp() AND (delivery_lease_until IS NULL OR delivery_lease_until<=statement_timestamp()),delivery_attempt
 FROM commands WHERE id = $1 FOR UPDATE`, id), &observedAt, &dispatchExpired, &attempts)
	if err == sql.ErrNoRows {
		return Command{}, fmt.Errorf("command %w", ErrNotFound)
	}
	if err != nil {
		return Command{}, err
	}
	if cmd.TenantID != tenantID || cmd.DeviceID != deviceID {
		// Deliberately indistinguishable from a command that does not exist:
		// confirming that the ID belongs to another tenant or device would leak
		// that tenant's data to the caller.
		return Command{}, fmt.Errorf("command %w", ErrNotFound)
	}
	ctx, span := startCommandSpan(withCommandParent(ctx, cmd.traceParent), "command.ack", cmd.ID, trace.SpanKindInternal, trace.WithTimestamp(receivedAt))
	defer func() { endCommandSpan(span, retErr) }()
	span.SetAttributes(attribute.String("iot.command.ack.status", string(normalized.Status)))
	if cmd.Status == contracts.CommandStatusSent {
		commandElapsed(span, "iot.command.ack_wait_ms", cmd.UpdatedAt, observedAt)
	}
	// ACK delivery is at-least-once. Duplicate or late ACKs are harmless and
	// must not turn a healthy consumer into an error loop.
	if cmd.Result != nil {
		var equal bool
		if err = tx.QueryRowContext(ctx, `SELECT result=$2::jsonb FROM commands WHERE id=$1`, id, encoded).Scan(&equal); err != nil {
			return Command{}, err
		}
		if !equal {
			return Command{}, ErrAcknowledgementConflict
		}
		return cmd, tx.Commit()
	}
	next := cmd.Status
	event := string(normalized.Status)
	// The database observed this ACK when its locking SELECT began. Apply the
	// same inclusive deadlines as the expiry scan, even if no scanner has run.
	if dispatchExpired && (next == CommandStatusCreated || next == CommandStatusPublished) {
		next = CommandStatusExpired
		if _, err = tx.ExecContext(ctx, `INSERT INTO command_events(command_id,event_type,detail) VALUES ($1,'expired',jsonb_build_object('reason','dispatch_window_elapsed','deliveryAttempts',$2::int))`, id, attempts); err != nil {
			return Command{}, err
		}
	}
	if next == contracts.CommandStatusSent && !cmd.DeadlineAt.IsZero() && !observedAt.Before(cmd.DeadlineAt) {
		next = contracts.CommandStatusTimeout
		if _, err = tx.ExecContext(ctx, `INSERT INTO command_events(command_id,event_type) VALUES($1,'timeout')`, id); err != nil {
			return Command{}, err
		}
	}
	if next == contracts.CommandStatusTimeout || next == contracts.CommandStatusFailed || next == contracts.CommandStatusExpired {
		event = "late_ack"
	} else {
		next, err = contracts.AdvanceCommandStatus(cmd.Status, contracts.CommandEvent(normalized.Status))
		if err != nil {
			return Command{}, err
		}
	}
	now := time.Now().UTC()
	_, err = tx.ExecContext(ctx, `UPDATE commands SET status=$1,updated_at=$2,result=$4::jsonb,delivery_lease_until=NULL WHERE id=$3`, next, now, id, encoded)
	if err != nil {
		return Command{}, err
	}
	cmd.Status = next
	cmd.UpdatedAt = now
	cmd.Result = &normalized
	if _, err = tx.ExecContext(ctx, `INSERT INTO command_ack(command_id,tenant_id,device_id,ack_status,ack_payload,created_at)
 VALUES($1,$2,$3,$4,$5::jsonb,$6)`, id, tenantID, deviceID, normalized.Status, encoded, now); err != nil {
		return Command{}, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO command_events(command_id,event_type,detail) VALUES($1,$2,$3::jsonb)`, id, event, encoded); err != nil {
		return Command{}, err
	}
	if err = tx.Commit(); err != nil {
		return Command{}, err
	}
	if s.metrics != nil {
		s.metrics.commandLatency.Observe(max(0, observedAt.Sub(cmd.CreatedAt).Seconds()))
	}
	if normalized.Status == contracts.CommandStatusFailed {
		span.SetStatus(codes.Error, "device reported failure")
	}
	return cmd, nil
}

func (s *PostgresStore) ClaimCommandsForDispatchContext(ctx context.Context, limit int, lease time.Duration) ([]Command, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	if limit < 1 {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `WITH claimed AS (
  SELECT id FROM commands WHERE status = 'created' AND next_dispatch_at <= NOW() AND expires_at > clock_timestamp() AND dispatch_attempts < $3
  AND delivery_attempt < $3 AND delivery_lease_until IS NULL AND NOT delivery_revoked
  ORDER BY created_at, id FOR UPDATE SKIP LOCKED LIMIT $1
) UPDATE commands c SET dispatch_attempts = c.dispatch_attempts + 1, next_dispatch_at = NOW() + $2::interval, updated_at = NOW()
FROM claimed WHERE c.id = claimed.id
RETURNING c.id, c.tenant_id, c.device_id, c.status, c.payload, c.created_at, c.updated_at, c.dispatch_attempts, c.deadline_at, c.result, c.trace_parent,c.expires_at`, limit, lease.String(), maxDispatchAttempts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanCommands(rows)
}

// MarkCommandPublishedContext transitions a command from created to published once the
// dispatcher wrote it to Kafka. The deadline is NOT started here; it begins
// only when device-worker confirms the MQTT downlink via MarkCommandSentContext.
// The claimed attempt and lease fence a delayed completion from an older owner.
func (s *PostgresStore) MarkCommandPublishedContext(ctx context.Context, id string, attempt int) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	_, err := s.updateCommandsWithEvent(ctx, `UPDATE commands SET status = 'published', updated_at = NOW()
 WHERE id = $1 AND status = 'created' AND dispatch_attempts = $2 AND next_dispatch_at > NOW() AND expires_at > clock_timestamp() RETURNING id`, "published", id, attempt)
	return err
}

// MarkCommandSentContext transitions a command to sent once the MQTT downlink
// succeeded, and starts the ACK deadline. It accepts both 'created' and
// 'published' as the prior state: the worker can confirm the MQTT downlink
// before the dispatcher's MarkCommandPublishedContext commit lands (dispatcher writes
// Kafka first, then updates the row), so requiring strictly 'published' would
// race and leave the command stuck in published with no deadline.
func (s *PostgresStore) MarkCommandSentContext(ctx context.Context, cmd Command, deadline time.Time) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	_, err := s.updateCommandsWithEvent(ctx, `UPDATE commands SET status = 'sent', deadline_at = $3, updated_at = NOW(), delivery_lease_until = NULL
 WHERE id = $1 AND delivery_attempt = $2 AND delivery_lease_until IS NOT NULL
 AND status IN ('created', 'published') RETURNING id`, "delivered", cmd.ID, cmd.deliveryAttempt, deadline)
	return err
}

func (s *PostgresStore) RescheduleCommandContext(ctx context.Context, id string, attempt int, retryAfter time.Duration) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	_, err := s.db.ExecContext(ctx, `UPDATE commands SET next_dispatch_at = NOW() + $3::interval, updated_at = NOW()
 WHERE id = $1 AND status = 'created' AND dispatch_attempts = $2 AND next_dispatch_at > NOW() AND expires_at > clock_timestamp()`, id, attempt, retryAfter.String())
	return err
}

// An active delivery lease may still produce a broker confirmation. Let it
// finish before expiring the dispatch window. Sent commands use only the ACK deadline.
func (s *PostgresStore) ExpireCommandsContext(ctx context.Context, now time.Time) (int64, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	expired, err := s.updateCommandBatchWithEvent(ctx, `status='expired',updated_at=statement_timestamp(),delivery_lease_until=NULL`,
		`status IN ('created','published') AND expires_at<=statement_timestamp() AND (delivery_lease_until IS NULL OR delivery_lease_until<=statement_timestamp())`, "expired")
	if err != nil {
		return 0, err
	}
	timedOut, err := s.updateCommandBatchWithEvent(ctx, `status='timeout',updated_at=$1`, `status='sent' AND deadline_at <= $1`, "timeout", now)
	return expired + timedOut, err
}

// RecoverStaleCommandsContext expires abandoned worker leases and retries using
// the same command ID. When a send was admitted, a missing response leaves its
// outcome unknown. Revoked or exhausted sends wait for the ACK window, then
// time out; a command that never got admission can safely fail immediately.
func (s *PostgresStore) RecoverStaleCommandsContext(ctx context.Context, staleBefore time.Time, maxAttempts int) (int64, int64, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	requeued, err := s.updateCommandBatchWithEvent(ctx, `status='created',next_dispatch_at=NOW(),updated_at=NOW(),delivery_lease_until=NULL`,
		`status IN ('created','published') AND expires_at>statement_timestamp() AND NOT delivery_revoked AND dispatch_attempts < $2 AND delivery_attempt < $2
		AND (delivery_lease_until <= NOW() OR (status='published' AND delivery_lease_until IS NULL AND updated_at <= $1))`, "requeued", staleBefore, maxAttempts)
	if err != nil {
		return 0, 0, err
	}
	failed, err := s.updateCommandBatchWithEvent(ctx, `status='failed',updated_at=NOW()`,
		`expires_at>statement_timestamp() AND delivery_attempt=0 AND dispatch_attempts >= $2 AND ((status='created' AND next_dispatch_at <= NOW()) OR (status='published' AND updated_at <= $1))`, "failed", staleBefore, maxAttempts)
	if err != nil {
		return requeued, 0, err
	}
	timedOut, err := s.updateCommandBatchWithEvent(ctx, `status='timeout',updated_at=NOW(),delivery_lease_until=NULL`,
		`status IN ('created','published') AND expires_at>statement_timestamp() AND delivery_attempt>0 AND (delivery_revoked OR dispatch_attempts >= $2 OR delivery_attempt >= $2)
		AND (delivery_lease_until IS NULL OR delivery_lease_until <= NOW()) AND updated_at <= $1`, "timeout", staleBefore, maxAttempts)
	return requeued, failed + timedOut, err
}

// Skip locked commands and bound each sweep. State and audit remain one atomic
// statement, so a slow ACK cannot hold up dispatch of an unrelated command.
func (s *PostgresStore) updateCommandBatchWithEvent(ctx context.Context, assignment, predicate, event string, args ...any) (int64, error) {
	args = append(args, event)
	rows, err := s.db.QueryContext(ctx, `WITH picked AS (
 SELECT id, updated_at FROM commands WHERE `+predicate+` ORDER BY created_at,id LIMIT 500 FOR UPDATE SKIP LOCKED
 ), changed AS (
 UPDATE commands SET `+assignment+` WHERE id IN (SELECT id FROM picked) RETURNING id,trace_parent,updated_at,status,delivery_attempt
 ), audited AS (
 INSERT INTO command_events(command_id,event_type,detail) SELECT id,$`+strconv.Itoa(len(args))+`,
 CASE WHEN status='expired' THEN jsonb_build_object('reason','dispatch_window_elapsed','deliveryAttempts',delivery_attempt) ELSE '{}'::jsonb END FROM changed RETURNING command_id
 ) SELECT changed.id,changed.trace_parent,picked.updated_at,changed.updated_at FROM changed JOIN picked USING(id) JOIN audited ON audited.command_id=changed.id`, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var count int64
	for rows.Next() {
		var id, parent string
		var since, transitionedAt time.Time
		if err := rows.Scan(&id, &parent, &since, &transitionedAt); err != nil {
			return 0, err
		}
		_, span := startCommandSpan(withCommandParent(ctx, parent), "command."+event, id, trace.SpanKindInternal)
		switch event {
		case "expired":
			span.SetStatus(codes.Error, "dispatch window expired")
		case "timeout":
			commandElapsed(span, "iot.command.ack_wait_ms", since, transitionedAt)
			span.SetStatus(codes.Error, "ACK deadline exceeded")
		case "failed":
			span.SetStatus(codes.Error, "dispatch attempts exhausted")
		}
		span.End()
		count++
	}
	return count, rows.Err()
}

func (s *PostgresStore) updateCommandsWithEvent(ctx context.Context, query, event string, args ...any) (int64, error) {
	// One statement makes both writes atomic and uses just one pool connection.
	args = append(args, event)
	result, err := s.db.ExecContext(ctx, `WITH changed AS (`+query+`)
 INSERT INTO command_events (command_id, event_type) SELECT id, $`+strconv.Itoa(len(args))+` FROM changed`, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (s *PostgresStore) ListCommandsPageContext(ctx context.Context, page PageRequest) ([]Command, string, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	page, err := NormalizeListRequest(page, "commands")
	if err != nil {
		return nil, "", err
	}
	createdAt, id, err := decodePageCursor(page, "commands")
	if err != nil {
		return nil, "", err
	}
	direction, operator := "DESC", "<"
	if page.Sort == "asc" {
		direction, operator = "ASC", ">"
	}
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`SELECT id,tenant_id,device_id,status,payload,created_at,updated_at,dispatch_attempts,deadline_at,result,trace_parent,expires_at
 FROM commands WHERE tenant_id=$1 AND ($2::timestamptz IS NULL OR (created_at,id) %s ($2,$3))
 AND ($4='' OR device_id=$4) AND ($5='' OR status=$5)
 AND ($6::timestamptz IS NULL OR created_at >= $6) AND ($7::timestamptz IS NULL OR created_at < $7)
 ORDER BY created_at %s,id %s LIMIT $8`, operator, direction, direction), page.TenantID, nullTime(createdAt), id, page.DeviceID, page.Status, listBoundTime(page.StartTime, page.HasStartTime), listBoundTime(page.EndTime, page.HasEndTime), page.Size+1)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var out []Command
	next := ""
	var budget responsePageBudget
	for rows.Next() {
		cmd, err := scanCommandRow(rows)
		if err != nil {
			return nil, "", err
		}
		accepted, err := budget.accept(commandListBytes(cmd), len(out), page.Size)
		if err != nil {
			return nil, "", err
		}
		if !accepted {
			last := out[len(out)-1]
			next = encodePageCursor(page, "commands", last.CreatedAt, last.ID)
			break
		}
		out = append(out, cmd)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	return out, next, nil
}

type commandRows interface {
	Next() bool
	Scan(...any) error
	Err() error
}

func scanCommands(rows commandRows) ([]Command, error) {
	var out []Command
	for rows.Next() {
		cmd, err := scanCommandRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, cmd)
	}
	return out, rows.Err()
}

// AdmitCommandDelivery reserves one attempt before a worker publishes to MQTT.
// It shares the device lock with lifecycle/protocol changes; the winner decides
// whether an unstarted downlink can be submitted. No device lock spans I/O.
func (s *PostgresStore) AdmitCommandDelivery(ctx context.Context, event Command, lease time.Duration) (Command, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Command{}, err
	}
	defer tx.Rollback()
	if err = requireDownlink(ctx, tx, event.TenantID, event.DeviceID); errors.Is(err, ErrReadOnlyProtocol) {
		return Command{}, ErrNotFound
	}
	if err != nil {
		return Command{}, err
	}
	row := tx.QueryRowContext(ctx, `WITH locked AS MATERIALIZED (SELECT id,expires_at FROM commands WHERE id=$1 AND tenant_id=$2 AND device_id=$3 FOR UPDATE)
 UPDATE commands SET delivery_attempt=delivery_attempt+1,delivery_lease_until=clock_timestamp()+$5::interval,updated_at=clock_timestamp()
 WHERE id=(SELECT id FROM locked WHERE expires_at > clock_timestamp()) AND dispatch_attempts=$4 AND status IN ('created','published')
 AND delivery_lease_until IS NULL AND NOT delivery_revoked AND delivery_attempt < $6
 RETURNING id,tenant_id,device_id,status,payload,created_at,updated_at,dispatch_attempts,deadline_at,result,trace_parent,expires_at,delivery_attempt,delivery_lease_until`,
		event.ID, event.TenantID, event.DeviceID, event.DispatchAttempts, lease.String(), maxDispatchAttempts)
	var attempt int
	var until time.Time
	cmd, err := scanCommandRow(row, &attempt, &until)
	if errors.Is(err, sql.ErrNoRows) {
		return Command{}, ErrNotFound
	}
	if err != nil {
		return Command{}, err
	}
	cmd.deliveryAttempt, cmd.deliveryUntil = attempt, until
	return cmd, tx.Commit()
}

func (s *PostgresStore) GetCommandContext(ctx context.Context, id string) (Command, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	cmd, err := scanCommandRow(s.db.QueryRowContext(ctx, `SELECT id,tenant_id,device_id,status,payload,created_at,updated_at,dispatch_attempts,deadline_at,result,trace_parent,expires_at FROM commands WHERE id=$1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Command{}, ErrNotFound
	}
	return cmd, err
}

func scanCommandRow(rows interface{ Scan(...any) error }, extra ...any) (Command, error) {
	var cmd Command
	var payload []byte
	var deadline sql.NullTime
	var result []byte
	fields := []any{&cmd.ID, &cmd.TenantID, &cmd.DeviceID, &cmd.Status, &payload, &cmd.CreatedAt, &cmd.UpdatedAt, &cmd.DispatchAttempts, &deadline, &result, &cmd.traceParent, &cmd.ExpiresAt}
	if err := rows.Scan(append(fields, extra...)...); err != nil {
		return Command{}, err
	}
	cmd.Payload = json.RawMessage(payload)
	if len(result) > 0 {
		if err := json.Unmarshal(result, &cmd.Result); err != nil {
			return Command{}, err
		}
	}
	if deadline.Valid {
		cmd.DeadlineAt = deadline.Time
	}
	return cmd, nil
}

func revokeCommandDelivery(ctx context.Context, tx *sql.Tx, tenant, device string) error {
	// An admitted publish might already have reached the broker. Keep its
	// ACK path open, but never submit another delivery after revocation.
	if _, err := tx.ExecContext(ctx, `UPDATE commands SET delivery_revoked=true WHERE tenant_id=$1 AND device_id=$2
			AND status IN ('created','published') AND delivery_attempt>0`, tenant, device); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `WITH canceled AS (
			UPDATE commands SET status='failed',updated_at=now() WHERE tenant_id=$1 AND device_id=$2
			AND status IN ('created','published') AND expires_at>statement_timestamp() AND delivery_attempt=0 RETURNING id)
			INSERT INTO command_events(command_id,event_type,detail)
			SELECT id,'failed','{"reason":"device_access_disabled"}'::jsonb FROM canceled`, tenant, device)
	return err
}

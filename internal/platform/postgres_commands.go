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

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/ota"
)

// Keep this projection in scanCommandRow order. Operation-specific columns follow it.
const commandColumns = `c.id,c.tenant_id,c.device_id,c.status,c.payload,c.created_at,c.updated_at,c.dispatch_attempts,c.deadline_at,c.result,c.trace_parent,c.expires_at`

// CreateCommandWithKey atomically reuses a tenant-scoped request key. A changed
// device, payload or TTL conflicts instead of executing a second device action.
func (s *PostgresStore) CreateCommandWithKey(ctx context.Context, tenantID, deviceID, key string, payload json.RawMessage) (Command, error) {
	return s.CreateCommandWithTTL(ctx, tenantID, deviceID, key, payload, nil)
}

// CreateCommandWithTTL fixes the dispatch window at creation, including on retries.
func (s *PostgresStore) CreateCommandWithTTL(ctx context.Context, tenantID, deviceID, key string, payload json.RawMessage, ttlSeconds *int32) (Command, error) {
	return s.createCommand(ctx, tenantID, deviceID, key, payload, ttlSeconds, nil)
}

func (s *PostgresStore) createCommand(ctx context.Context, tenantID, deviceID, key string, payload json.RawMessage, ttlSeconds *int32, bind func(context.Context, *sql.Tx, string) error) (created Command, retErr error) {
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
	if bind != nil {
		if err := bind(ctx, tx, cmd.ID); err != nil {
			return Command{}, err
		}
	}
	if err = tx.Commit(); err != nil {
		return Command{}, err
	}
	return cmd, nil
}

func findIdempotentCommand(ctx context.Context, tx *sql.Tx, tenant, device, key string, payload []byte, ttl int32) (Command, error) {
	var matched bool
	row := tx.QueryRowContext(ctx, `SELECT `+commandColumns+`,
 (device_id=$3 AND payload=$4::jsonb AND expires_at-created_at=make_interval(secs=>$5::int)) FROM commands c WHERE tenant_id=$1 AND idempotency_key=$2`, tenant, key, device, payload, ttl)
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
	var lease sql.NullTime
	var attempts int
	var sameResult, abandoned bool
	cmd, err := scanCommandRow(tx.QueryRowContext(ctx, `SELECT `+commandColumns+`,
 statement_timestamp(),delivery_lease_until,delivery_attempt,COALESCE(result=$2::jsonb,false),`+command.AbandonedSQL+`
 FROM commands c WHERE id=$1 AND tenant_id=$3 FOR UPDATE`, id, encoded, tenantID, s.ackTimeout.String(), maxDispatchAttempts), &observedAt, &lease, &attempts, &sameResult, &abandoned)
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
		if !sameResult {
			return Command{}, fmt.Errorf("%w: different execution result", ErrAcknowledgementConflict)
		}
		return cmd, tx.Commit()
	}
	decision, err := (command.Observation{
		Status: cmd.Status, Attempts: attempts, ObservedAt: observedAt, Abandoned: abandoned,
		ExpiresAt: cmd.ExpiresAt, LeaseUntil: lease.Time, DeadlineAt: cmd.DeadlineAt,
	}).FirstResult(normalized.Status)
	if err != nil {
		return Command{}, err
	}
	if decision.Before != "" {
		reason := command.TimeoutReason(decision.Status, cmd.DeadlineAt)
		span.SetAttributes(attribute.String("iot.command.timeout_reason", reason))
		if _, err = tx.ExecContext(ctx, `INSERT INTO command_events(command_id,event_type,detail)
 VALUES ($1,$2,jsonb_build_object('reason',$3::text))`, id, decision.Before, reason); err != nil {
			return Command{}, err
		}
	}
	now := observedAt.UTC()
	_, err = tx.ExecContext(ctx, `UPDATE commands SET status=$1,updated_at=$2,result=$4::jsonb,delivery_lease_until=NULL WHERE id=$3`, decision.Status, now, id, encoded)
	if err != nil {
		return Command{}, err
	}
	cmd.Status = decision.Status
	cmd.UpdatedAt = now
	cmd.Result = &normalized
	if _, err = tx.ExecContext(ctx, `INSERT INTO command_ack(command_id,tenant_id,device_id,ack_status,ack_payload,created_at)
 VALUES($1,$2,$3,$4,$5::jsonb,$6)`, id, tenantID, deviceID, normalized.Status, encoded, now); err != nil {
		return Command{}, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO command_events(command_id,event_type,detail) VALUES($1,$2,$3::jsonb)`, id, decision.Event, encoded); err != nil {
		return Command{}, err
	}
	if err = tx.Commit(); err != nil {
		return Command{}, err
	}
	if s.metrics != nil {
		if decision.Before == "timeout" {
			s.metrics.commandTimeouts.WithLabelValues(cmd.TimeoutReason()).Inc()
		}
		timing := "on_time"
		if decision.Event == "late_ack" {
			timing = "late"
		}
		s.metrics.firstResults.WithLabelValues(string(normalized.Status), timing).Inc()
		s.metrics.commandLatency.Observe(max(0, observedAt.Sub(cmd.CreatedAt).Seconds()))
	}
	if normalized.Status == contracts.CommandStatusFailed {
		span.SetStatus(codes.Error, "device reported failure")
	}
	return cmd, nil
}

// next_dispatch_at fences the current publisher and any retry backoff.
// Claiming the final attempt consumes its budget immediately, but must not
// let a later command overtake it before publication or lease expiry.
const dispatchQueueSQL = `c.status='created' AND c.expires_at>statement_timestamp()
  AND c.delivery_attempt<$3 AND c.delivery_lease_until IS NULL
  AND NOT c.delivery_revoked AND ` + ota.DispatchAllowedSQL

const dispatchBudgetSQL = `c.dispatch_attempts-c.delivery_dispatch<$3`
const dispatchCandidateSQL = dispatchQueueSQL + ` AND ` + dispatchBudgetSQL + ` AND c.next_dispatch_at<=statement_timestamp()`
const dispatchBlockerSQL = dispatchQueueSQL + ` AND (` + dispatchBudgetSQL + ` OR c.next_dispatch_at>statement_timestamp())`

func (s *PostgresStore) ClaimCommandsForDispatchContext(ctx context.Context, limit int, lease time.Duration) ([]Command, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	if limit < 1 {
		return nil, nil
	}
	started := time.Now()
	rows, err := s.db.QueryContext(ctx, `WITH blockers AS NOT MATERIALIZED (
  SELECT tenant_id,device_id,created_at,id FROM commands c WHERE `+dispatchBlockerSQL+`
), claimed AS (
  SELECT id FROM commands c WHERE `+dispatchCandidateSQL+`
    AND NOT EXISTS (
      SELECT 1 FROM blockers prior
      WHERE (prior.tenant_id,prior.device_id)=(c.tenant_id,c.device_id)
        AND (prior.created_at,prior.id)<(c.created_at,c.id)
    )
  ORDER BY created_at, id FOR UPDATE OF c SKIP LOCKED LIMIT $1
) UPDATE commands c SET dispatch_attempts = c.dispatch_attempts + 1, next_dispatch_at = NOW() + $2::interval, updated_at = NOW()
FROM claimed WHERE c.id = claimed.id
RETURNING `+commandColumns, limit, lease.String(), maxDispatchAttempts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	commands, err := scanCommands(rows)
	for i := range commands {
		c := &commands[i]
		c.publishUntil = command.LocalDeadline(started, c.UpdatedAt, c.ExpiresAt)
	}
	return commands, err
}

// MarkCommandPublishedContext transitions a command from created to published once the
// dispatcher wrote it to Kafka. The deadline is NOT started here; it begins
// only when device-worker confirms the MQTT downlink via MarkCommandSentContext.
// The claimed attempt and lease fence a delayed completion from an older owner.
func (s *PostgresStore) MarkCommandPublishedContext(ctx context.Context, id string, attempt int) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return s.transitionCommand(ctx, command.Publish, `notification_pending=true,updated_at=NOW()`,
		`id=$1 AND dispatch_attempts=$2 AND delivery_lease_until IS NULL AND NOT delivery_revoked AND next_dispatch_at>NOW() AND expires_at>clock_timestamp()`, id, attempt)
}

// MarkCommandSentContext transitions a command to sent once the MQTT downlink
// succeeded, and starts the ACK deadline. It accepts both 'created' and
// 'published' as the prior state: the worker can confirm the MQTT downlink
// before the dispatcher's MarkCommandPublishedContext commit lands (dispatcher writes
// Kafka first, then updates the row), so requiring strictly 'published' would
// race and leave the command stuck in published with no deadline.
func (s *PostgresStore) MarkCommandSentContext(ctx context.Context, cmd Command, ackTimeout time.Duration) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return s.transitionCommand(ctx, command.Deliver, `deadline_at=statement_timestamp()+$3::interval,updated_at=statement_timestamp(),delivery_lease_until=NULL`,
		`id=$1 AND delivery_attempt=$2 AND delivery_attempt>0 AND delivery_lease_until IS NOT NULL`, cmd.ID, cmd.deliveryAttempt, ackTimeout.String())
}

func (s *PostgresStore) RescheduleCommandContext(ctx context.Context, id string, attempt int, retryAfter time.Duration) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	_, err := s.db.ExecContext(ctx, `UPDATE commands SET next_dispatch_at = NOW() + $3::interval, updated_at = NOW()
 WHERE id = $1 AND status = 'created' AND dispatch_attempts = $2 AND delivery_lease_until IS NULL AND NOT delivery_revoked AND next_dispatch_at > NOW() AND expires_at > clock_timestamp()`, id, attempt, retryAfter.String())
	return err
}

func (s *PostgresStore) ExpireCommandsContext(ctx context.Context) (int64, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return (command.Sweeper{DB: s.db, Observe: s.observeCommandSweep}).Expire(ctx)
}

func (s *PostgresStore) RecoverStaleCommandsContext(ctx context.Context, staleFor time.Duration, maxAttempts int) (int64, int64, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return (command.Sweeper{DB: s.db, Observe: s.observeCommandSweep}).Recover(ctx, staleFor, maxAttempts)
}

func (s *PostgresStore) observeCommandSweep(ctx context.Context, event, reason, id, parent string, since, transitionedAt time.Time) {
	_, span := startCommandSpan(withCommandParent(ctx, parent), "command."+event, id, trace.SpanKindInternal)
	switch event {
	case "expired":
		span.SetStatus(codes.Error, "dispatch window expired")
	case "timeout":
		if s.metrics != nil {
			s.metrics.commandTimeouts.WithLabelValues(reason).Inc()
		}
		span.SetAttributes(attribute.String("iot.command.timeout_reason", reason))
		if reason == "delivery_unknown" {
			span.SetStatus(codes.Error, "MQTT delivery unconfirmed")
			break
		}
		commandElapsed(span, "iot.command.ack_wait_ms", since, transitionedAt)
		span.SetStatus(codes.Error, "ACK deadline exceeded")
	case "failed":
		span.SetStatus(codes.Error, "dispatch attempts exhausted")
	}
	span.End()
}

func (s *PostgresStore) transitionCommand(ctx context.Context, transition command.Transition, assignment, predicate string, args ...any) error {
	rule := transition.Rule()
	args = append(args, rule.To, rule.Event)
	_, err := s.db.ExecContext(ctx, `WITH changed AS (
 UPDATE commands SET status=$`+strconv.Itoa(len(args)-1)+`,`+assignment+`
 WHERE `+rule.SourceSQL()+` AND `+predicate+` RETURNING id)
 INSERT INTO command_events (command_id,event_type) SELECT id, $`+strconv.Itoa(len(args))+` FROM changed`, args...)
	return err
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
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`SELECT `+commandColumns+`
 FROM commands c WHERE tenant_id=$1 AND ($2::timestamptz IS NULL OR (created_at,id) %s ($2,$3))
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
// whether an unstarted downlink can be submitted. Any notice issued since
// the previous admission can win. Consume the entire range atomically so a
// delayed reminder cannot start a second delivery after lease recovery.
func (s *PostgresStore) AdmitCommandDelivery(ctx context.Context, event Command, lease time.Duration) (Command, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	for {
		cmd, err := s.tryAdmitCommandDelivery(ctx, event, lease)
		if !errors.Is(err, errNotificationBusy) {
			return cmd, err
		}
		// The transaction has released its device and rollout locks. Wait
		// in autocommit, then recheck all eligibility in a fresh transaction.
		if _, err := s.db.ExecContext(ctx, `SELECT id FROM commands WHERE id=$1 FOR UPDATE`, event.ID); err != nil {
			return Command{}, err
		}
	}
}

func (s *PostgresStore) tryAdmitCommandDelivery(ctx context.Context, event Command, lease time.Duration) (Command, error) {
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
	cutoff, err := lockNotificationCommand(ctx, tx, event)
	if err != nil {
		return Command{}, err
	}
	started := time.Now()
	row := tx.QueryRowContext(ctx, `WITH locked AS MATERIALIZED (SELECT id,expires_at FROM commands WHERE id=$1 AND tenant_id=$2 AND device_id=$3 FOR UPDATE)
 UPDATE commands c SET delivery_dispatch=dispatch_attempts,notification_pending=false,
 delivery_attempt=delivery_attempt+1,delivery_lease_until=clock_timestamp()+$5::interval,updated_at=clock_timestamp()
 WHERE id=(SELECT id FROM locked WHERE expires_at > clock_timestamp()) AND
 (($4>delivery_dispatch AND $4<=dispatch_attempts) OR ($4=0 AND dispatch_attempts=0 AND delivery_attempt=0))
 AND `+command.Deliver.Rule().SourceSQL()+`
 AND delivery_lease_until IS NULL AND NOT delivery_revoked AND delivery_attempt < $6
 AND ($7::timestamptz IS NULL OR $7>clock_timestamp())
 RETURNING `+commandColumns+`,delivery_attempt,delivery_lease_until`,
		event.ID, event.TenantID, event.DeviceID, event.DispatchAttempts, lease.String(), maxDispatchAttempts, cutoff)
	var attempt int
	var until time.Time
	cmd, err := scanCommandRow(row, &attempt, &until)
	if errors.Is(err, sql.ErrNoRows) {
		return Command{}, ErrNotFound
	}
	if err != nil {
		return Command{}, err
	}
	cmd.deliveryAttempt, cmd.deliveryUntil = attempt, command.LocalDeadline(started, cmd.UpdatedAt, until)
	cmd.publishUntil = command.LocalDeadline(started, cmd.UpdatedAt, cmd.ExpiresAt)
	return cmd, tx.Commit()
}

func (s *PostgresStore) GetCommandContext(ctx context.Context, id string) (Command, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	cmd, err := scanCommandRow(s.db.QueryRowContext(ctx, `SELECT `+commandColumns+` FROM commands c WHERE id=$1`, id))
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

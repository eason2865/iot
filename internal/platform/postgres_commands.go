package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"iot/internal/command"
	"iot/internal/contracts"
	"iot/internal/ota"
)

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
	if err := validateCommandInput(tenantID, deviceID, payload); err != nil {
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
	if err := checkCommandCapacity(tenantID, deviceID, normalized); err != nil {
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
	command, matched, err := command.FindRequest(ctx, tx, tenant, device, key, payload, ttl)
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
	locked, err := command.LockResult(ctx, tx, id, tenantID, encoded, s.ackTimeout)
	cmd, observedAt := locked.Record, locked.Observation.ObservedAt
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
	ctx, span := startCommandSpan(withCommandParent(ctx, cmd.TraceParent), "command.ack", cmd.ID, trace.SpanKindInternal, trace.WithTimestamp(receivedAt))
	defer func() { endCommandSpan(span, retErr) }()
	span.SetAttributes(attribute.String("iot.command.ack.status", string(normalized.Status)))
	if cmd.Status == contracts.CommandStatusSent {
		commandElapsed(span, "iot.command.ack_wait_ms", cmd.UpdatedAt, observedAt)
	}
	// ACK delivery is at-least-once. Duplicate or late ACKs are harmless and
	// must not turn a healthy consumer into an error loop.
	if cmd.Result != nil {
		if !locked.SameResult {
			return Command{}, fmt.Errorf("%w: different execution result", ErrAcknowledgementConflict)
		}
		return cmd, tx.Commit()
	}
	decision, err := locked.Observation.FirstResult(normalized.Status)
	if err != nil {
		return Command{}, err
	}
	if err = command.RecordResult(ctx, tx, id, decision, normalized.Status, encoded, observedAt); err != nil {
		return Command{}, err
	}
	cmd.Status = decision.Status
	cmd.UpdatedAt = observedAt.UTC()
	cmd.Result = &normalized
	if decision.Before != "" {
		span.SetAttributes(attribute.String("iot.command.timeout_reason", cmd.TimeoutReason()))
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

func (s *PostgresStore) ClaimCommandsForDispatchContext(ctx context.Context, limit int, lease time.Duration) ([]Command, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	if limit < 1 {
		return nil, nil
	}
	started := time.Now()
	rows, err := s.db.QueryContext(ctx, `WITH blockers AS NOT MATERIALIZED (
  SELECT tenant_id,device_id,created_at,id FROM commands c WHERE `+command.DispatchBlockerSQL+` AND `+ota.DispatchAllowedSQL+`
), claimed AS (
  SELECT id FROM commands c WHERE `+command.DispatchCandidateSQL+` AND `+ota.DispatchAllowedSQL+`
    AND NOT EXISTS (
      SELECT 1 FROM blockers prior
      WHERE (prior.tenant_id,prior.device_id)=(c.tenant_id,c.device_id)
        AND (prior.created_at,prior.id)<(c.created_at,c.id)
    )
  ORDER BY created_at, id FOR UPDATE OF c SKIP LOCKED LIMIT $1
) UPDATE commands c SET dispatch_attempts = c.dispatch_attempts + 1, dispatch_lease_until = NOW() + $2::interval, updated_at = NOW()
FROM claimed WHERE c.id = claimed.id
RETURNING `+command.Columns, limit, lease.String(), maxDispatchAttempts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	commands, err := command.Dispatched(rows, started)
	return commands, err
}

func (s *PostgresStore) MarkCommandPublishedContext(ctx context.Context, id string, attempt int) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return command.Published(ctx, s.db, id, attempt)
}

func (s *PostgresStore) MarkCommandSentContext(ctx context.Context, cmd Command, ackTimeout time.Duration) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return command.Delivered(ctx, s.db, cmd.ID, cmd.DeliveryAttempt, ackTimeout)
}

func (s *PostgresStore) RescheduleCommandContext(ctx context.Context, id string, attempt int, retryAfter time.Duration) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return command.Reschedule(ctx, s.db, id, attempt, retryAfter)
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
	var filter = command.Filter{TenantID: page.TenantID, DeviceID: page.DeviceID, Status: page.Status, Ascending: page.Sort == "asc", AfterID: id, Limit: page.Size + 1}
	if !createdAt.IsZero() {
		filter.After = &createdAt
	}
	if page.HasStartTime {
		filter.From = &page.StartTime
	}
	if page.HasEndTime {
		filter.To = &page.EndTime
	}
	rows, err := command.List(ctx, s.db, filter)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var out []Command
	next := ""
	var budget responsePageBudget
	for rows.Next() {
		cmd, err := rows.Record()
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
	cmd, err := command.ReserveDelivery(ctx, tx, event.Notice(), lease, cutoff)
	if errors.Is(err, sql.ErrNoRows) {
		return Command{}, ErrNotFound
	}
	if err != nil {
		return Command{}, err
	}
	return cmd, tx.Commit()
}

func (s *PostgresStore) GetCommandContext(ctx context.Context, id string) (Command, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	cmd, err := command.Get(ctx, s.db, id)
	if errors.Is(err, sql.ErrNoRows) {
		return Command{}, ErrNotFound
	}
	return cmd, err
}

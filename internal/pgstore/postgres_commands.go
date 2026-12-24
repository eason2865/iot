package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"iot/internal/command"
	commandtrace "iot/internal/command/observe"
	commandpg "iot/internal/command/postgres"
	"iot/internal/contracts"
	"iot/internal/readmodel"
)

// CreateCommandWithKey atomically reuses a tenant-scoped request key. A changed
// device, payload or TTL conflicts instead of executing a second device action.
func (s *PostgresStore) CreateCommandWithKey(ctx context.Context, tenantID, deviceID, key string, payload json.RawMessage) (command.Record, error) {
	return s.CreateCommandWithTTL(ctx, tenantID, deviceID, key, payload, nil)
}

// CreateCommandWithTTL fixes the dispatch window at creation, including on retries.
func (s *PostgresStore) CreateCommandWithTTL(ctx context.Context, tenantID, deviceID, key string, payload json.RawMessage, ttlSeconds *int32) (command.Record, error) {
	result, err := s.createCommand(ctx, tenantID, deviceID, key, payload, ttlSeconds, nil)
	if isTransientStoreError(err) {
		return result, errors.Join(contracts.ErrStoreUnavailable, err)
	}
	return result, err
}

func (s *PostgresStore) createCommand(ctx context.Context, tenantID, deviceID, key string, payload json.RawMessage, ttlSeconds *int32, bind func(context.Context, *sql.Tx, string) error) (created command.Record, retErr error) {
	ttl := int32(300)
	if ttlSeconds != nil {
		ttl = *ttlSeconds
	}
	if ttl < 1 || ttl > 86400 {
		return command.Record{}, fmt.Errorf("%w: ttlSeconds must be 1..86400", contracts.ErrInvalidPayload)
	}
	ctx, span := commandtrace.Start(ctx, "command.create", "", trace.SpanKindInternal)
	defer func() {
		if created.ID != "" {
			span.SetAttributes(attribute.String("iot.command.id", created.ID))
		}
		commandtrace.End(span, retErr)
	}()
	if err := command.ValidateInput(tenantID, deviceID, payload); err != nil {
		return command.Record{}, err
	}
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	if err := contracts.ValidateIdempotencyKey(key); err != nil {
		return command.Record{}, err
	}
	// A single device under maintenance must not occupy the whole pool.
	// Only a failed pre-insert lock can restart here. Keep the caller's
	// original deadline and recheck the key and device on every attempt.
	for backoff := 50 * time.Millisecond; ; backoff = min(400*time.Millisecond, 2*backoff) {
		cmd, err := s.tryCreateCommand(ctx, tenantID, deviceID, key, payload, ttl, bind)
		if !errors.Is(err, errDeviceLockBusy) {
			return cmd, err
		}
		select {
		case <-ctx.Done():
			return command.Record{}, ctx.Err()
		case <-time.After(backoff/2 + rand.N(backoff/2)):
		}
	}
}

var errDeviceLockBusy = errors.New("device locked during command creation")

func (s *PostgresStore) tryCreateCommand(ctx context.Context, tenantID, deviceID, key string, payload json.RawMessage, ttl int32, bind func(context.Context, *sql.Tx, string) error) (command.Record, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return command.Record{}, err
	}
	defer tx.Rollback()
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	// PostgreSQL expands numeric exponents in JSONB. Check that exact stored
	// representation before accepting a command the dispatcher cannot deliver.
	var normalized []byte
	if err := tx.QueryRowContext(ctx, `SELECT $1::jsonb`, []byte(payload)).Scan(&normalized); err != nil {
		return command.Record{}, err
	}
	if err := command.CheckCapacity(tenantID, deviceID, normalized); err != nil {
		return command.Record{}, err
	}
	payload = normalized
	if key != "" {
		if existing, err := findIdempotentCommand(ctx, tx, tenantID, deviceID, key, payload, ttl); !errors.Is(err, sql.ErrNoRows) {
			return existing, err
		}
	}
	if err := checkDownlink(ctx, tx, tenantID, deviceID, lockDownlinkDevice+" NOWAIT"); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
			return command.Record{}, errDeviceLockBusy
		}
		// An identical request may have committed before the device was disabled
		// between the original key lookup and the device check.
		if key != "" && (contracts.IsNotFound(err) || errors.Is(err, contracts.ErrReadOnlyProtocol)) {
			if existing, lookupErr := findIdempotentCommand(ctx, tx, tenantID, deviceID, key, payload, ttl); !errors.Is(lookupErr, sql.ErrNoRows) {
				return existing, lookupErr
			}
		}
		return command.Record{}, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return command.Record{}, err
	}
	cmd := command.Record{ID: id.String(), TenantID: tenantID, DeviceID: deviceID, Status: contracts.CommandStatusCreated, Payload: payload}
	// The created event must follow the insert winner, including concurrent
	// retries. Return both from a single database round trip.
	err = tx.QueryRowContext(ctx, `WITH inserted AS (
 INSERT INTO commands (id,tenant_id,device_id,status,payload,next_dispatch_at,created_at,updated_at,idempotency_key,trace_parent,expires_at)
 VALUES ($1,$2,$3,$4,$5,statement_timestamp(),statement_timestamp(),statement_timestamp(),NULLIF($7,''),$8,statement_timestamp()+make_interval(secs=>$6::int))
 ON CONFLICT (tenant_id,idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING id,created_at,updated_at,expires_at
 ), logged AS (
 INSERT INTO command_events (command_id,event_type) SELECT id,'created' FROM inserted
 )
 SELECT created_at,updated_at,expires_at FROM inserted`, cmd.ID, tenantID, deviceID, cmd.Status, []byte(payload), ttl, key, commandtrace.Parent(ctx)).Scan(&cmd.CreatedAt, &cmd.UpdatedAt, &cmd.ExpiresAt)
	if err == sql.ErrNoRows {
		return findIdempotentCommand(ctx, tx, tenantID, deviceID, key, payload, ttl)
	} else if err != nil {
		return command.Record{}, err
	}
	if bind != nil {
		if err := bind(ctx, tx, cmd.ID); err != nil {
			return command.Record{}, err
		}
	}
	if err = tx.Commit(); err != nil {
		return command.Record{}, err
	}
	return cmd, nil
}

func findIdempotentCommand(ctx context.Context, tx *sql.Tx, tenant, device, key string, payload []byte, ttl int32) (command.Record, error) {
	existing, matched, err := commandpg.FindRequest(ctx, tx, tenant, device, key, payload, ttl)
	if err == nil && !matched {
		return command.Record{}, command.ErrIdempotencyConflict
	}
	return existing, err
}

func (s *PostgresStore) AckCommandResultContext(ctx context.Context, id, tenantID, deviceID string, input contracts.CommandResult) (acked command.Record, retErr error) {
	receivedAt := time.Now()
	if err := contracts.ValidateDeviceIdentity(tenantID, deviceID); err != nil {
		return command.Record{}, err
	}
	if err := contracts.ValidateCommandID(id); err != nil {
		return command.Record{}, err
	}
	normalized, err := contracts.NormalizeCommandResult(input)
	if err != nil {
		return command.Record{}, err
	}
	encoded, err := json.Marshal(normalized)
	if err != nil {
		return command.Record{}, err
	}
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return command.Record{}, err
	}
	defer tx.Rollback()
	locked, err := commandpg.LockResult(ctx, tx, id, tenantID, encoded, s.ackTimeout)
	cmd, observedAt := locked.Record, locked.Observation.ObservedAt
	if err == sql.ErrNoRows {
		return command.Record{}, fmt.Errorf("command %w", contracts.ErrNotFound)
	}
	if err != nil {
		return command.Record{}, err
	}
	if cmd.TenantID != tenantID || cmd.DeviceID != deviceID {
		// Deliberately indistinguishable from a command that does not exist:
		// confirming that the ID belongs to another tenant or device would leak
		// that tenant's data to the caller.
		return command.Record{}, fmt.Errorf("command %w", contracts.ErrNotFound)
	}
	ctx, span := commandtrace.Start(commandtrace.WithParent(ctx, cmd.TraceParent), "command.ack", cmd.ID, trace.SpanKindInternal, trace.WithTimestamp(receivedAt))
	defer func() { commandtrace.End(span, retErr) }()
	span.SetAttributes(attribute.String("iot.command.ack.status", string(normalized.Status)))
	if cmd.Status == contracts.CommandStatusSent {
		commandtrace.Elapsed(span, "iot.command.ack_wait_ms", cmd.UpdatedAt, observedAt)
	}
	// ACK delivery is at-least-once. Duplicate or late ACKs are harmless and
	// must not turn a healthy consumer into an error loop.
	if cmd.Result != nil {
		if !locked.SameResult {
			return command.Record{}, fmt.Errorf("%w: different execution result", command.ErrAcknowledgementConflict)
		}
		return cmd, tx.Commit()
	}
	decision, err := locked.Observation.FirstResult(normalized.Status)
	if err != nil {
		return command.Record{}, err
	}
	if err = commandpg.RecordResult(ctx, tx, id, decision, normalized.Status, encoded, observedAt); err != nil {
		return command.Record{}, err
	}
	cmd.Status = decision.Status
	cmd.UpdatedAt = observedAt.UTC()
	cmd.Result = &normalized
	if decision.Before != "" {
		span.SetAttributes(attribute.String("iot.command.timeout_reason", cmd.TimeoutReason()))
	}
	if err = tx.Commit(); err != nil {
		return command.Record{}, err
	}
	if s.metrics != nil {
		if decision.Before == "timeout" {
			s.metrics.IncCommandTimeout(cmd.TimeoutReason())
		}
		timing := "on_time"
		if decision.Event == "late_ack" {
			timing = "late"
		}
		s.metrics.ObserveFirstResult(string(normalized.Status), timing, observedAt.Sub(cmd.CreatedAt))
	}
	if normalized.Status == contracts.CommandStatusFailed {
		span.SetStatus(codes.Error, "device reported failure")
	}
	return cmd, nil
}

func (s *PostgresStore) MarkCommandPublishedContext(ctx context.Context, id string, attempt int) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return commandpg.Published(ctx, s.db, id, attempt)
}

func (s *PostgresStore) MarkCommandSentContext(ctx context.Context, cmd command.Record, ackTimeout time.Duration) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return commandpg.Delivered(ctx, s.db, cmd.ID, cmd.DeliveryAttempt, ackTimeout)
}

func (s *PostgresStore) RescheduleCommandContext(ctx context.Context, id string, attempt int, retryAfter time.Duration) error {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return commandpg.Reschedule(ctx, s.db, id, attempt, retryAfter)
}

func (s *PostgresStore) ExpireCommandsContext(ctx context.Context) (int64, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return (commandpg.Sweeper{DB: s.db, Observe: s.observeCommandSweep}).Expire(ctx)
}

func (s *PostgresStore) RecoverStaleCommandsContext(ctx context.Context, staleFor time.Duration, maxAttempts int) (int64, int64, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return (commandpg.Sweeper{DB: s.db, Observe: s.observeCommandSweep}).Recover(ctx, staleFor, maxAttempts)
}

func (s *PostgresStore) observeCommandSweep(ctx context.Context, event, reason, id, parent string, since, transitionedAt time.Time) {
	_, span := commandtrace.Start(commandtrace.WithParent(ctx, parent), "command."+event, id, trace.SpanKindInternal)
	switch event {
	case "expired":
		span.SetStatus(codes.Error, "dispatch window expired")
	case "timeout":
		if s.metrics != nil {
			s.metrics.IncCommandTimeout(reason)
		}
		span.SetAttributes(attribute.String("iot.command.timeout_reason", reason))
		if reason == "delivery_unknown" {
			span.SetStatus(codes.Error, "MQTT delivery unconfirmed")
			break
		}
		commandtrace.Elapsed(span, "iot.command.ack_wait_ms", since, transitionedAt)
		span.SetStatus(codes.Error, "ACK deadline exceeded")
	case "failed":
		span.SetStatus(codes.Error, "dispatch attempts exhausted")
	}
	span.End()
}

func (s *PostgresStore) ListCommandsPageContext(ctx context.Context, page readmodel.PageRequest) ([]command.Record, string, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	page, err := readmodel.NormalizeListRequest(page, "commands")
	if err != nil {
		return nil, "", err
	}
	createdAt, id, err := readmodel.DecodePageCursor(page, "commands")
	if err != nil {
		return nil, "", err
	}
	var filter = commandpg.Filter{TenantID: page.TenantID, DeviceID: page.DeviceID, Status: page.Status, Ascending: page.Sort == "asc", AfterID: id, Limit: page.Size + 1}
	if !createdAt.IsZero() {
		filter.After = &createdAt
	}
	if page.HasStartTime {
		filter.From = &page.StartTime
	}
	if page.HasEndTime {
		filter.To = &page.EndTime
	}
	rows, err := commandpg.List(ctx, s.db, filter)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var out []command.Record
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
			next = readmodel.EncodePageCursor(page, "commands", last.CreatedAt, last.ID)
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
func (s *PostgresStore) AdmitCommandDelivery(ctx context.Context, event command.Record, lease time.Duration) (command.Record, error) {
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
			return command.Record{}, err
		}
	}
}

func (s *PostgresStore) tryAdmitCommandDelivery(ctx context.Context, event command.Record, lease time.Duration) (command.Record, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return command.Record{}, err
	}
	defer tx.Rollback()
	if err = requireDownlink(ctx, tx, event.TenantID, event.DeviceID); errors.Is(err, contracts.ErrReadOnlyProtocol) {
		return command.Record{}, contracts.ErrNotFound
	}
	if err != nil {
		return command.Record{}, err
	}
	cutoff, err := lockNotificationCommand(ctx, tx, event)
	if err != nil {
		return command.Record{}, err
	}
	cmd, err := commandpg.ReserveDelivery(ctx, tx, event.Notice(), lease, cutoff)
	if errors.Is(err, sql.ErrNoRows) {
		return command.Record{}, contracts.ErrNotFound
	}
	if err != nil {
		return command.Record{}, err
	}
	return cmd, tx.Commit()
}

func (s *PostgresStore) GetCommandByKeyContext(ctx context.Context, tenant, device, key string) (command.Record, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	cmd, err := commandpg.GetByKey(ctx, s.db, tenant, device, key)
	if errors.Is(err, sql.ErrNoRows) {
		return command.Record{}, contracts.ErrNotFound
	}
	return cmd, err
}

func (s *PostgresStore) GetCommandContext(ctx context.Context, id string) (command.Record, error) {
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	cmd, err := commandpg.Get(ctx, s.db, id)
	if errors.Is(err, sql.ErrNoRows) {
		return command.Record{}, contracts.ErrNotFound
	}
	return cmd, err
}

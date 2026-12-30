package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"iot/internal/command"
	commandapp "iot/internal/command/application"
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
	started := time.Now()
	defer func() { s.commandTiming("create", created.ID, started) }()
	ctx, span := commandtrace.Start(ctx, "command.create", "", trace.SpanKindInternal)
	defer func() {
		if created.ID != "" {
			span.SetAttributes(attribute.String("iot.command.id", created.ID))
		}
		commandtrace.End(span, retErr)
	}()
	request, err := command.NewCreation(tenantID, deviceID, key, payload, ttlSeconds)
	if err != nil {
		return command.Record{}, err
	}
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return commandapp.Create(ctx, request, func(run commandapp.CreateAttempt) (command.Record, error) {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return command.Record{}, err
		}
		startedTx := time.Now()
		var record command.Record
		defer func() { s.commandTiming("create_tx", record.ID, startedTx) }()
		defer tx.Rollback()
		scope := &creationTx{Creation: commandpg.Creation{Context: ctx, Tx: tx}, bind: bind}
		record, err = run(scope)
		if err != nil {
			return command.Record{}, err
		}
		if err := tx.Commit(); err != nil {
			return command.Record{}, err
		}
		select {
		case s.commandWake <- struct{}{}:
		default:
		}
		return record, nil
	})
}

type creationTx struct {
	commandpg.Creation
	bind func(context.Context, *sql.Tx, string) error
}

func (t *creationTx) LockDownlink(tenant, device string) error {
	err := checkDownlink(t.Context, t.Tx, tenant, device, lockDownlinkDevice+" NOWAIT")
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
		return commandapp.ErrDeviceBusy
	}
	return err
}

func (t *creationTx) Insert(request command.Creation) (command.Record, error) {
	record, err := t.Creation.Insert(request)
	if err == nil && t.bind != nil {
		err = t.bind(t.Context, t.Tx, record.ID)
	}
	return record, err
}

func (s *PostgresStore) AckCommandResultContext(ctx context.Context, id, tenantID, deviceID string, input contracts.CommandResult) (acked command.Record, retErr error) {
	defer s.commandTiming("ack", id, time.Now())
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
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	conn, err := s.acquire(ctx, "pg_acquire_command_ack")
	if err != nil {
		return command.Record{}, err
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return command.Record{}, err
	}
	defer s.commandTiming("ack_tx", id, time.Now())
	defer tx.Rollback()
	scope := commandpg.Results{Context: ctx, Tx: tx, Grace: s.ackTimeout}
	cmd, decision, err := commandapp.Acknowledge(&scope, id, tenantID, deviceID, normalized)
	previous, observedAt := scope.Previous, scope.ObservedAt
	// Keep conflicts and write failures on the original trace without
	// attaching an unrelated device's result to it.
	if previous.ID != "" && previous.TenantID == tenantID && previous.DeviceID == deviceID {
		_, span := commandtrace.Start(commandtrace.WithParent(ctx, previous.TraceParent), "command.ack", previous.ID, trace.SpanKindInternal, trace.WithTimestamp(receivedAt))
		defer func() { commandtrace.End(span, retErr) }()
		span.SetAttributes(attribute.String("iot.command.ack.status", string(normalized.Status)))
		if previous.Status == contracts.CommandStatusSent {
			commandtrace.Elapsed(span, "iot.command.ack_wait_ms", previous.UpdatedAt, observedAt)
		}

		if decision.Before != "" {
			span.SetAttributes(attribute.String("iot.command.timeout_reason", cmd.TimeoutReason()))
		}
		if err == nil && decision.Event != "" && normalized.Status == contracts.CommandStatusFailed {
			span.SetStatus(codes.Error, "device reported failure")
		}
	}
	if err != nil {
		return command.Record{}, err
	}
	if err = tx.Commit(); err != nil {
		return command.Record{}, err
	}
	if decision.Event != "" && s.metrics != nil {
		if decision.Before == "timeout" {
			s.metrics.IncCommandTimeout(cmd.TimeoutReason())
		}
		timing := "on_time"
		if decision.Event == "late_ack" {
			timing = "late"
		}
		s.metrics.ObserveFirstResult(string(normalized.Status), timing, observedAt.Sub(cmd.CreatedAt))
	}

	return cmd, nil
}

func (s *PostgresStore) MarkCommandPublishedContext(ctx context.Context, id string, attempt int) error {
	defer s.commandTiming("published", id, time.Now())
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return commandpg.Published(ctx, s.db, id, attempt)
}

func (s *PostgresStore) MarkCommandSentContext(ctx context.Context, cmd command.Record, ackTimeout time.Duration) error {
	defer s.commandTiming("sent", cmd.ID, time.Now())
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return s.commandTransitions().Delivered(ctx, cmd.ID, cmd.DeliveryAttempt, ackTimeout, s.ackTimeout)
}

func (s *PostgresStore) RescheduleCommandContext(ctx context.Context, id string, attempt int, retryAfter time.Duration) error {
	defer s.commandTiming("retry", id, time.Now())
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return commandpg.Reschedule(ctx, s.db, id, attempt, retryAfter)
}

func (s *PostgresStore) ExpireCommandsContext(ctx context.Context) (int64, error) {
	defer s.commandTiming("expire", "", time.Now())
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return s.commandTransitions().Expire(ctx)
}

func (s *PostgresStore) RecoverStaleCommandsContext(ctx context.Context, staleFor time.Duration, maxAttempts int) (int64, int64, error) {
	defer s.commandTiming("recover", "", time.Now())
	ctx, cancel := postgresOperationContext(ctx)
	defer cancel()
	return s.commandTransitions().Recover(ctx, staleFor, maxAttempts)
}

func (s *PostgresStore) commandTransitions() commandpg.Transitions {
	return commandpg.Transitions{DB: s.db, Observe: s.observeCommandTransition}
}

func (s *PostgresStore) observeCommandTransition(ctx context.Context, event, reason, id, parent string, since, transitionedAt time.Time) {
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
	var budget readmodel.PageBudget
	for rows.Next() {
		cmd, err := rows.Record()
		if err != nil {
			return nil, "", err
		}
		accepted, err := budget.Accept(commandListBytes(cmd), len(out), page.Size)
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
	defer s.commandTiming("admit", event.ID, time.Now())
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
	conn, err := s.acquire(ctx, "pg_acquire_command_admission")
	if err != nil {
		return command.Record{}, err
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return command.Record{}, err
	}
	defer s.commandTiming("admit_tx", event.ID, time.Now())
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

// Stages are fixed labels. Never put command IDs, request keys or payloads
// in the time series. Only slow operations emit a correlation ID.
func (s *PostgresStore) commandTiming(stage, id string, started time.Time) {
	elapsed := time.Since(started)
	s.metrics.ObserveDuration("pg_command_"+stage, elapsed)
	if elapsed >= time.Second {
		slog.Warn("slow command database operation", "stage", stage, "command_id", id, "elapsed", elapsed)
	}
}

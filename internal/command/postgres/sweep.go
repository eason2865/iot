package postgres

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"iot/internal/command"
)

// Transitions applies and observes delivery and maintenance decisions.
type Transitions struct {
	DB      *sql.DB
	Observe func(ctx context.Context, event, reason, id, parent string, since, transitionedAt time.Time)
}

// An active delivery lease may still produce a broker confirmation. Let it
// finish before expiring the dispatch window. Sent commands use only the ACK deadline.
func (s Transitions) Expire(ctx context.Context) (int64, error) {
	expired, err := s.apply(ctx, command.Expire, finishSQL, elapsedSQL+` AND delivery_attempt=0`)
	if err != nil {
		return 0, err
	}
	unknown, err := s.apply(ctx, command.AbandonDelivery, finishSQL, elapsedSQL+` AND delivery_attempt>0`)
	if err != nil {
		return 0, err
	}
	timedOut, err := s.apply(ctx, command.Timeout, finishSQL, `deadline_at <= statement_timestamp()`)
	return expired + unknown + timedOut, err
}

// Clearing pending work does not discard the delivery attempts, original
// deadline or revocation fence used to explain terminal states.
const clearDispatchSQL = `notification_published_at=NULL,dispatch_lease_until=NULL`
const clearWorkSQL = clearDispatchSQL + `,delivery_lease_until=NULL`
const finishSQL = `updated_at=statement_timestamp(),` + clearWorkSQL

// A blocking read observes the database clock after the row lock. A sweep
// can use one indexed statement cutoff because it skips locked commands.
// $4 and $5 are the unconfirmed ACK grace period and the attempt limit.
const leaseEndedSQL = `(delivery_lease_until IS NULL OR delivery_lease_until<=observed_at)`
const elapsedSQL = `expires_at<=observed_at AND ` + leaseEndedSQL
const abandonedSQL = `delivery_attempt>0 AND (delivery_revoked OR delivery_attempt >= $5
        OR (status='created' AND notification_published_at IS NULL AND dispatch_attempts-delivery_dispatch >= $5
            AND (dispatch_lease_until IS NULL OR dispatch_lease_until<=observed_at)))
        AND ` + leaseEndedSQL + ` AND delivery_admitted_at <= observed_at-$4::interval`

// Recover expires abandoned worker leases and retries using
// the same command ID. When a send was admitted, a missing response leaves its
// outcome unknown. Revoked or exhausted sends wait for the ACK window, then
// time out; a command that never got admission can safely fail immediately.
func (s Transitions) Recover(ctx context.Context, staleFor time.Duration, maxAttempts int) (int64, int64, error) {
	// Waiting for a worker to pick up a publication must leave time to
	// redispatch within the default five-minute dispatch window.
	pickupWait := min(staleFor, 30*time.Second)
	requeued, err := s.apply(ctx, command.Requeue, `next_dispatch_at=statement_timestamp(),updated_at=statement_timestamp(),delivery_lease_until=NULL`,
		`expires_at>statement_timestamp() AND NOT delivery_revoked AND dispatch_attempts-delivery_dispatch < $5 AND delivery_attempt < $5
		AND (delivery_lease_until <= statement_timestamp() OR (status='published' AND delivery_lease_until IS NULL AND notification_published_at <= statement_timestamp()-$4::interval))`, pickupWait.String(), maxAttempts)
	if err != nil {
		return 0, 0, err
	}
	// A confirmed notification can still arrive after the last reminder.
	// Only fail an exhausted producer when no such notice is outstanding.
	failed, err := s.apply(ctx, command.FailDispatch, finishSQL,
		`expires_at>statement_timestamp() AND delivery_attempt=0 AND status='created' AND notification_published_at IS NULL
        AND dispatch_attempts >= $4 AND `+dispatchIdleSQL, maxAttempts)
	if err != nil {
		return requeued, 0, err
	}
	timedOut, err := s.apply(ctx, command.AbandonDelivery, finishSQL,
		`expires_at>statement_timestamp() AND `+abandonedSQL, staleFor.String(), maxAttempts)
	return requeued, failed + timedOut, err
}

// Skip locked commands and bound each sweep. State and audit remain one atomic
// statement, so a slow ACK cannot hold up dispatch of an unrelated command.
func (s Transitions) apply(ctx context.Context, transition command.Transition, assignment, predicate string, args ...any) (int64, error) {
	rule := transition.Rule()
	reason := transition.Reason()
	args = append([]any{rule.To, rule.Event, reason}, args...)
	rows, err := s.DB.QueryContext(ctx, `WITH picked AS (
 SELECT id, updated_at FROM commands CROSS JOIN (SELECT statement_timestamp() AS observed_at) clock
 WHERE `+sourceSQL(rule)+` AND `+predicate+`
 ORDER BY created_at,id LIMIT 500 FOR UPDATE OF commands SKIP LOCKED
 ), changed AS (
 UPDATE commands SET status=$1,`+assignment+` WHERE id IN (SELECT id FROM picked)
 RETURNING id,trace_parent,updated_at,status,delivery_attempt
 ), audited AS (
 INSERT INTO command_events(command_id,event_type,detail,created_at)
 SELECT id,$2,CASE WHEN status='expired' THEN jsonb_build_object('reason',$3::text,'deliveryAttempts',delivery_attempt)
 WHEN $3::text<>'' THEN jsonb_build_object('reason',$3::text) ELSE '{}'::jsonb END,updated_at
 FROM changed RETURNING command_id
 ) SELECT changed.id,changed.trace_parent,picked.updated_at,changed.updated_at
 FROM changed JOIN picked USING(id) JOIN audited ON audited.command_id=changed.id`, args...)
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
		if s.Observe != nil {
			s.Observe(ctx, rule.Event, reason, id, parent, since, transitionedAt)
		}
		count++
	}
	return count, rows.Err()
}

// Only command rules supply these literals. A static predicate lets PostgreSQL
// use the partial dispatch-expiry index even with a generic prepared plan.
func sourceSQL(rule command.Rule) string {
	statuses := make([]string, len(rule.From))
	for i, status := range rule.From {
		statuses[i] = "'" + strings.ReplaceAll(string(status), "'", "''") + "'"
	}
	return "status IN (" + strings.Join(statuses, ",") + ")"
}

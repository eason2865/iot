package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"iot/internal/telemetry/tdengine"
)

// The disposable postgres instance records commit times. A telemetry row's
// final version is the Worker's completion marker. received_at is assigned at ingress.
const telemetryResults = `SELECT msg_id, tenant_id, device_id, received_at, pg_xact_commit_timestamp(xmin)
 FROM telemetry_records WHERE tdengine_written AND msg_id LIKE $1 AND received_at >= $2`
const commandResults = `SELECT id, tenant_id, device_id, created_at, pg_xact_commit_timestamp(xmin)
 FROM commands WHERE status='acked' AND id=ANY($1)`

// A wall clock step can place a commit before the original send. Once
// PostgreSQL returns the committed row, monotonic time since the send is
// a conservative upper bound. Never discard that sample or count it as zero.
func observedLatency(o offer, received, done, observed time.Time) (time.Duration, time.Duration, bool) {
	upper := observed.Sub(o.start) + o.lag
	ingress, completion := received.Sub(o.start)+o.lag, done.Sub(o.start)+o.lag
	if received.Before(o.start) || done.Before(received) {
		if received.Before(o.start) {
			ingress = upper
		}
		return ingress, upper, true
	}
	return ingress, completion, false
}

func (f *fleet) verify(ctx context.Context, sent map[string]offer, command bool, prefix string, since time.Time) ([]time.Duration, error) {
	sql := telemetryResults
	args := []any{prefix + "%", since}
	if command {
		ids := make([]string, 0, len(sent))
		for id := range sent {
			ids = append(ids, id)
		}
		sql, args = commandResults, []any{ids}
	}
	rows, err := f.pg.QueryContext(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	times := make([]time.Duration, 0, len(sent))
	first := make([]time.Duration, 0, len(sent))
	var scheduling, service, remaining []time.Duration
	bounds := 0
	seen := make(map[string]bool, len(sent))
	for rows.Next() {
		var id, tenant, device string
		var received, done time.Time
		if err := rows.Scan(&id, &tenant, &device, &received, &done); err != nil {
			return nil, err
		}
		o, ok := sent[id]
		if !ok || o.device.id != device || o.device.tenant != tenant || seen[id] {
			return nil, fmt.Errorf("unexpected or repeated result %s", id)
		}
		seen[id] = true
		ingress, completion, uncertain := observedLatency(o, received, done, time.Now())
		if uncertain {
			if !f.soak {
				return nil, fmt.Errorf("clock mismatch for %s: sent=%s received=%s committed=%s", id, o.start.UTC(), received.UTC(), done.UTC())
			}
			bounds++
		}
		scheduling = append(scheduling, o.lag)
		service = append(service, completion-o.lag)
		if !uncertain {
			remaining = append(remaining, completion-ingress)
		}
		times = append(times, completion)
		first = append(first, ingress)
	}
	if len(times) == len(sent) && rows.Err() == nil {
		label := "ingress"
		if command {
			label = "created"
		}
		fmt.Printf("breakdown stage=%s kind=%s schedule_p95_ms=%.2f send_to_commit_p95_ms=%.2f after_ingress_p95_ms=%.2f ordered_count=%d\n", prefix, label, summarize(scheduling).quantile(95), summarize(service).quantile(95), summarize(remaining).quantile(95), len(remaining))
		fmt.Printf("stage=%s %s_p95_ms=%.2f clock_upper_bounds=%d\n", prefix, label, summarize(first).quantile(95), bounds)
	}
	return times, rows.Err()
}

func (f *fleet) verifyTD(ctx context.Context, prefix string, sent map[string]offer, since time.Time) error {
	// Only internal stage labels are used in this TDengine query.
	rows, err := f.td.QueryContext(ctx, fmt.Sprintf("SELECT msg_id,tenant_id,device_id FROM "+tdengine.DefaultTable+"_points WHERE ts >= %d AND metric='soc' AND reading=50 AND msg_id LIKE '%s%%'", since.UnixMilli(), prefix))
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := make(map[string]bool, len(sent))
	for rows.Next() {
		var id, tenant, device string
		if err := rows.Scan(&id, &tenant, &device); err != nil {
			return err
		}
		o, ok := sent[id]
		if !ok || o.device.id != device || o.device.tenant != tenant || seen[id] {
			return fmt.Errorf("unexpected or duplicate TDengine row %s", id)
		}
		seen[id] = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(seen) != len(sent) {
		return fmt.Errorf("TDengine matched %d/%d", len(seen), len(sent))
	}
	return nil
}

type stage struct {
	start               time.Time
	label               string
	command             bool
	rate, count, offset int
}

func (f *fleet) findCommand(ctx context.Context, m *meter, key string) (string, error) {
	var id string
	err := f.pg.QueryRowContext(ctx,
		"SELECT id FROM commands WHERE tenant_id=$1 AND device_id=$2 AND idempotency_key=$3",
		m.tenant, m.id, key).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return id, err
}

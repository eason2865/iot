package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"time"
)

type offer struct {
	id     string
	device *meter
	start  time.Time
	lag    time.Duration
	err    error
}

func quantile(samples []time.Duration, percent int) float64 {
	if len(samples) == 0 {
		return 0
	}
	return float64(samples[(len(samples)*percent-1)/100]) / float64(time.Millisecond)
}

func report(kind string, n int, times []time.Duration) {
	slices.Sort(times)
	fmt.Printf("%s target=%d count=%d p50_ms=%.2f p95_ms=%.2f p99_ms=%.2f\n", kind, n, len(times), quantile(times, 50), quantile(times, 95), quantile(times, 99))
}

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
		slices.Sort(first)
		slices.Sort(scheduling)
		slices.Sort(service)
		slices.Sort(remaining)
		fmt.Printf("breakdown stage=%s kind=%s schedule_p95_ms=%.2f send_to_commit_p95_ms=%.2f after_ingress_p95_ms=%.2f ordered_count=%d\n", prefix, label, quantile(scheduling, 95), quantile(service, 95), quantile(remaining, 95), len(remaining))
		fmt.Printf("stage=%s %s_p95_ms=%.2f clock_upper_bounds=%d\n", prefix, label, quantile(first, 95), bounds)
	}
	return times, rows.Err()
}

func (f *fleet) verifyTD(ctx context.Context, prefix string, sent map[string]offer, since time.Time) error {
	// Only internal stage labels are used in this TDengine query.
	rows, err := f.td.QueryContext(ctx, fmt.Sprintf("SELECT msg_id,tenant_id,device_id FROM telemetry_v2_points WHERE ts >= %d AND metric='soc' AND reading=50 AND msg_id LIKE '%s%%'", since.UnixMilli(), prefix))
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

// One pacer per stream keeps at most one timer armed. When the last
// offers are closer together than the timer resolution, wake once for
// the tail and yield until each actual deadline. Never publish early.
func waitForOffer(ctx context.Context, timer *time.Timer, scheduled, end time.Time) error {
	const precision = 2 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		delay := time.Until(scheduled)
		if delay <= 0 {
			return nil
		}
		if end.Sub(scheduled) <= precision {
			if delay <= precision {
				runtime.Gosched()
				continue
			}
			delay -= precision
		}
		timer.Reset(delay)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// Pace by scheduled start, with bounded in-flight work. A saturated producer
// cannot silently turn an open-loop target into a slower closed-loop test.
func (f *fleet) stream(ctx context.Context, step stage) (bool, error) {
	command, rate := step.command, step.rate
	kind := "telemetry"
	if command {
		kind = "command"
	}
	if step.label == "warmup" {
		kind += "_warmup"
	} else if step.label == "fleet" {
		kind = "fleet"
	}
	prefix := step.label + "-"
	offers := make([]offer, step.count)
	duration := time.Duration(step.count) * time.Second / time.Duration(rate)
	slots := make(chan struct{}, 128)
	var wg sync.WaitGroup
	start := step.start
	if start.IsZero() {
		start = time.Now()
	}
	// All containers share a clock. Bound both scans to this stage while
	// retaining the message prefix and exact tenant/device/ID checks.
	since := start.Add(-time.Second)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for i := range offers {
		slots <- struct{}{}
		if ctx.Err() != nil {
			<-slots
			wg.Wait()
			return false, ctx.Err()
		}
		// A delayed scheduler must not truncate a soak window. Allow the
		// bounded senders to drain and report a missed rate separately.
		if elapsed := time.Since(start); elapsed >= duration && (!f.soak || elapsed >= duration+5*time.Second) {
			<-slots
			offers = offers[:i]
			break
		}
		o := &offers[i]
		o.device = f.meters[(i+step.offset)%len(f.meters)]
		o.id = fmt.Sprintf("%s%d", prefix, i)
		// Reserve a bounded slot before the scheduled time. Timer jitter at
		// the window boundary must not discard already scheduled operations.
		scheduled := start.Add(time.Second * time.Duration(i) / time.Duration(rate))
		if err := waitForOffer(ctx, timer, scheduled, start.Add(duration)); err != nil {
			<-slots
			wg.Wait()
			return false, err
		}
		wg.Go(func() {
			defer func() { <-slots }()
			// Anchor the database comparison at send time. A wall clock
			// adjustment since the start must not alter monotonic queue time.
			o.start = time.Now()
			o.lag = o.start.Sub(scheduled)
			if o.err = ctx.Err(); o.err != nil {
				return
			}
			if command {
				o.id, o.err = f.request(ctx, o.device, true)
			} else {
				o.err = o.device.sample(o.id)
			}
		})
	}
	wg.Wait()
	sent := make(map[string]offer, len(offers))
	var unavailableCount, found int
	var maxLag time.Duration
	lateStarts := 0
	for _, o := range offers {
		maxLag = max(maxLag, o.lag)
		if o.start.Sub(start) >= duration {
			lateStarts++
		}
		if o.err != nil {
			var failed *unavailable
			if !command || !f.soak || !errors.As(o.err, &failed) || failed.key == "" {
				return false, o.err
			}
			unavailableCount++
			id, err := f.findCommand(ctx, o.device, failed.key)
			if err != nil {
				return false, err
			}
			if id == "" {
				continue
			}
			found++
			o.id = id
		}
		if _, ok := sent[o.id]; ok {
			return false, fmt.Errorf("duplicate ID %s", o.id)
		}
		sent[o.id] = o
	}
	fmt.Printf("%s rate=%d attempted=%d accepted=%d elapsed_s=%.2f max_schedule_lag_ms=%.2f\n", kind, rate, len(offers), len(sent)-found, time.Since(start).Seconds(), float64(maxLag)/float64(time.Millisecond))
	if unavailableCount > 0 {
		fmt.Printf("command_response_failures=%d found_by_key=%d unresolved=%d\n", unavailableCount, found, unavailableCount-found)
	}
	if lateStarts > 0 {
		fmt.Printf("late_starts kind=%s count=%d\n", kind, lateStarts)
	}
	if len(sent) == 0 {
		return false, fmt.Errorf("no traffic")
	}
	limit := time.Minute
	if f.soak {
		// Allow the two-minute compensation grace period and a scan.
		limit = 4 * time.Minute
	}
	drain, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	var samples []time.Duration
	for {
		times, err := f.verify(drain, sent, command, prefix, since)
		if err != nil {
			return false, fmt.Errorf("%s verified %d/%d: %w", kind, len(samples), len(sent), err)
		}
		samples = times
		if len(samples) == len(sent) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	elapsed := time.Since(start)
	if command {
		if err := f.checkDeliveries(ctx); err != nil {
			return false, err
		}
	}
	report(kind, rate, samples)
	fmt.Printf("%s rate=%d completion_window_s=%.2f duplicates=%d ack_errors=%d\n", kind, rate, elapsed.Seconds(), f.duplicates.Load(), f.failures.Load())
	if !command {
		if err := f.verifyTD(drain, prefix, sent, since); err != nil {
			return false, err
		}
	}
	if f.failures.Load() > 0 || f.live() != len(f.meters) {
		return false, fmt.Errorf("device disconnected or ack failed")
	}
	if len(offers) < step.count {
		return false, fmt.Errorf("%s offered %d/%d requests", kind, len(offers), step.count)
	}
	return unavailableCount > 0 || lateStarts > 0 || quantile(samples, 95) > 2000, nil
}

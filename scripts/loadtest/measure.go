package main

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
)

type offer struct {
	id     string
	device *meter
	start  time.Time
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
 FROM telemetry_records WHERE tdengine_written AND msg_id LIKE $1`
const commandResults = `SELECT id, tenant_id, device_id, created_at, pg_xact_commit_timestamp(xmin)
 FROM commands WHERE status='acked' AND id=ANY($1)`

func (f *fleet) verify(ctx context.Context, sent map[string]offer, command bool, prefix string) ([]time.Duration, error) {
	sql := telemetryResults
	var arg any = prefix + "%"
	if command {
		ids := make([]string, 0, len(sent))
		for id := range sent {
			ids = append(ids, id)
		}
		sql, arg = commandResults, ids
	}
	rows, err := f.pg.QueryContext(ctx, sql, arg)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	times := make([]time.Duration, 0, len(sent))
	first := make([]time.Duration, 0, len(sent))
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
		if done.Before(o.start) {
			return nil, fmt.Errorf("clock mismatch for %s", id)
		}
		times = append(times, done.Sub(o.start))
		first = append(first, received.Sub(o.start))
	}
	if len(times) == len(sent) && rows.Err() == nil {
		label := "ingress"
		if command {
			label = "created"
		}
		slices.Sort(first)
		fmt.Printf("stage=%s %s_p95_ms=%.2f\n", prefix, label, quantile(first, 95))
	}
	return times, rows.Err()
}

func (f *fleet) verifyTD(ctx context.Context, prefix string, sent map[string]offer) error {
	// Only internal stage labels are used in this TDengine query.
	rows, err := f.td.QueryContext(ctx, fmt.Sprintf("SELECT msg_id,tenant_id,device_id FROM telemetry_v2_points WHERE metric='soc' AND reading=50 AND msg_id LIKE '%s%%'", prefix))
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
	label               string
	command             bool
	rate, count, offset int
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
	start := time.Now()
	for i := range offers {
		if delay := time.Until(start.Add(time.Second * time.Duration(i) / time.Duration(rate))); delay > 0 {
			time.Sleep(delay)
		}
		slots <- struct{}{}
		if ctx.Err() != nil {
			<-slots
			wg.Wait()
			return false, ctx.Err()
		}
		if time.Since(start) >= duration {
			<-slots
			offers = offers[:i]
			break
		}
		o := &offers[i]
		o.device = f.meters[(i+step.offset)%len(f.meters)]
		o.id = fmt.Sprintf("%s%d", prefix, i)
		wg.Go(func() {
			defer func() { <-slots }()
			o.start = time.Now()
			if command {
				o.id, o.err = f.request(ctx, o.device, true)
			} else {
				o.err = o.device.sample(o.id)
			}
		})
	}
	wg.Wait()
	sent := make(map[string]offer, len(offers))
	var first error
	for _, o := range offers {
		if o.err != nil {
			if first == nil {
				first = o.err
			}
			continue
		}
		if _, ok := sent[o.id]; ok {
			return false, fmt.Errorf("duplicate ID %s", o.id)
		}
		sent[o.id] = o
	}
	fmt.Printf("%s rate=%d attempted=%d accepted=%d elapsed_s=%.2f\n", kind, rate, len(offers), len(sent), time.Since(start).Seconds())
	if first != nil {
		return false, first
	}
	if len(sent) == 0 {
		return false, fmt.Errorf("no traffic")
	}
	drain, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	var samples []time.Duration
	for {
		times, err := f.verify(drain, sent, command, prefix)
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
	report(kind, rate, samples)
	fmt.Printf("%s rate=%d completion_window_s=%.2f duplicates=%d ack_errors=%d\n", kind, rate, elapsed.Seconds(), f.duplicates.Load(), f.failures.Load())
	if !command {
		if err := f.verifyTD(ctx, prefix, sent); err != nil {
			return false, err
		}
	}
	if f.failures.Load() > 0 || f.live() != len(f.meters) {
		return false, fmt.Errorf("device disconnected or ack failed")
	}
	return len(sent) < step.count || quantile(samples, 95) > 2000, nil
}

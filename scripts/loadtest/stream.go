package main

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type offer struct {
	id                 string
	device             *meter
	start              time.Time
	lag                time.Duration
	slotWait, response time.Duration
	err                error
}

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
	duration := time.Duration(step.count) * time.Second / time.Duration(rate)
	start := step.start
	if start.IsZero() {
		start = time.Now()
	}
	// All containers share a clock. Bound both scans to this stage while
	// retaining the message prefix and exact tenant/device/ID checks.
	since := start.Add(-time.Second)
	offers, err := f.sendOffers(ctx, step, start, duration, prefix)
	if err != nil {
		return false, err
	}
	sent := make(map[string]offer, len(offers))
	responses := make([]time.Duration, 0, len(offers))
	var slotWaits int
	var maxWait time.Duration
	var unavailableCount, found int
	var maxLag time.Duration
	lateStarts := 0
	for _, o := range offers {
		maxLag = max(maxLag, o.lag)
		responses = append(responses, o.response)
		if o.slotWait > 0 {
			slotWaits++
			maxWait = max(maxWait, o.slotWait)
		}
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
	fmt.Printf("schedule_histogram stage=%s kind=%s upper_ms=1,2,5,10,50,inf counts=%v\n", step.label, kind, scheduleHistogram(offers))
	fmt.Printf("sender stage=%s kind=%s slot_waits=%d max_slot_wait_ms=%.2f response_p95_ms=%.2f\n",
		step.label, kind, slotWaits, float64(maxWait)/float64(time.Millisecond), summarize(responses).quantile(95))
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
	latency := summarize(samples)
	latency.report(kind, rate)
	fmt.Printf("%s rate=%d completion_window_s=%.2f duplicates=%d ack_errors=%d\n", kind, rate, elapsed.Seconds(), f.duplicates.Load(), f.failures.Load())
	if !command {
		if err := f.verifyTD(drain, prefix, sent, since); err != nil {
			return false, err
		}
	}
	if err := f.deliveryError(); err != nil {
		return false, err
	}
	if online := f.live(); online != len(f.meters) {
		return false, fmt.Errorf("device disconnected: online=%d/%d", online, len(f.meters))
	}
	if len(offers) < step.count {
		return false, fmt.Errorf("%s offered %d/%d requests", kind, len(offers), step.count)
	}
	return unavailableCount > 0 || lateStarts > 0 || latency.quantile(95) > 2000, nil
}

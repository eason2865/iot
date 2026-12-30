package main

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"time"
)

// Wake early for the final offer at every rate, and for all offers in
// the last two milliseconds at high rates. Do not spin for a full interval.
func tailOffer(i, count int, remaining time.Duration) bool {
	return i == count-1 || remaining <= 2*time.Millisecond
}

// One pacer per stream keeps at most one timer armed. When the last
// offers are closer together than the timer resolution, wake once for
// the tail and yield until each actual deadline. Never publish early.
func waitForOffer(ctx context.Context, timer *time.Timer, scheduled time.Time, tail bool) error {
	const precision = 2 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		delay := time.Until(scheduled)
		if delay <= 0 {
			return nil
		}
		if tail {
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

// Count only waiting for capacity after the planned send time. Waiting in
// advance of a deadline (or arriving late at an available slot) is not backlog.
func reserveSlot(ctx context.Context, slots chan struct{}, scheduled time.Time) (time.Duration, error) {
	select {
	case slots <- struct{}{}:
		return 0, nil
	default:
	}
	start := time.Now()
	if scheduled.After(start) {
		start = scheduled
	}
	select {
	case slots <- struct{}{}:
		return max(0, time.Since(start)), nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// Pace by scheduled start, with bounded in-flight work. A saturated producer
// cannot silently turn an open-loop target into a slower closed-loop test.
func (f *fleet) sendOffers(ctx context.Context, step stage, start time.Time, duration time.Duration, prefix string) ([]offer, error) {
	command, rate := step.command, step.rate
	offers := make([]offer, step.count)
	slots := make(chan struct{}, 128)
	var wg sync.WaitGroup
	end := start.Add(duration)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for i := range offers {
		scheduled := start.Add(time.Second * time.Duration(i) / time.Duration(rate))
		wait, err := reserveSlot(ctx, slots, scheduled)
		if err != nil {
			wg.Wait()
			return nil, err
		}
		if ctx.Err() != nil {
			<-slots
			wg.Wait()
			return nil, ctx.Err()
		}
		// A delayed scheduler must not truncate a soak window. Allow the
		// bounded senders to drain and report a missed rate separately.
		if elapsed := time.Since(start); elapsed >= duration && (!f.soak || elapsed >= duration+5*time.Second) {
			<-slots
			offers = offers[:i]
			break
		}
		o := &offers[i]
		o.slotWait = wait
		o.device = f.meters[(i+step.offset)%len(f.meters)]
		o.id = fmt.Sprintf("%s%d", prefix, i)
		// Reserve a bounded slot before the scheduled time. Timer jitter at
		// the window boundary must not discard already scheduled operations.
		if err := waitForOffer(ctx, timer, scheduled, tailOffer(i, step.count, end.Sub(scheduled))); err != nil {
			<-slots
			wg.Wait()
			return nil, err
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
			o.response = time.Since(o.start)
		})
	}
	wg.Wait()
	return offers, nil
}

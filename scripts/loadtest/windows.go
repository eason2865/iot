package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime/trace"
	"sync"
	"time"
)

type windowResult struct {
	end     int
	stopped [3]bool
	err     error
}

func (f *fleet) window(ctx context.Context, start time.Time, offset, seconds, telemetry, commands, api int) windowResult {
	var wg sync.WaitGroup
	var stopped [3]bool
	var errs [3]error
	for i, rate := range []int{telemetry, commands} {
		wg.Go(func() {
			stopped[i], errs[i] = f.stream(ctx, stage{start: start, command: i == 1, rate: rate, count: seconds * rate, label: fmt.Sprintf("mix%d", offset), offset: (rate * offset) % len(f.meters)})
		})
	}
	wg.Go(func() { stopped[2], errs[2] = f.reads(ctx, api, seconds) })
	wg.Wait()
	return windowResult{offset + seconds, stopped, errors.Join(errs[:]...)}
}

// Allow verification to overlap the next window, but never accumulate
// unbounded work or shift the offered schedule to hide a slow verifier.
func (budget *mixedBudget) run(ctx context.Context, duration time.Duration, continuous bool, runWindow func(context.Context, time.Time, int, int) windowResult) error {
	if os.Getenv("CAPACITY_TRACE") == "1" {
		budget.recorder = trace.NewFlightRecorder(trace.FlightRecorderConfig{MinAge: 45 * time.Second, MaxBytes: 64 << 20})
		if err := budget.recorder.Start(); err != nil {
			return err
		}
		defer budget.recorder.Stop()
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	// Exclude connection setup from the first runtime counter delta.
	generatorCounters(0)
	started := time.Now()
	var pending <-chan windowResult
	check := func(r windowResult) error {
		generatorCounters(r.end)
		fmt.Printf("mixed active_s=%d wall_s=%.1f\n", r.end, time.Since(started).Seconds())
		if r.err != nil || r.stopped != [3]bool{} {
			if err := budget.snapshot(r.end); err != nil {
				return errors.Join(err, r.err)
			}
		}
		if r.err != nil {
			return r.err
		}
		return budget.observe(r.stopped)
	}
	for offset := 0; offset < int(duration.Seconds()); offset += int(mixedWindow.Seconds()) {
		seconds := min(int(mixedWindow.Seconds()), int(duration.Seconds())-offset)
		if !continuous {
			if err := check(runWindow(ctx, time.Now(), offset, seconds)); err != nil {
				return err
			}
			continue
		}
		start := started.Add(time.Duration(offset) * time.Second)
		for time.Until(start) > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case result := <-pending:
				if err := check(result); err != nil {
					return err
				}
				pending = nil
			case <-time.After(time.Until(start)):
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		current := make(chan windowResult, 1)
		wg.Go(func() { current <- runWindow(ctx, start, offset, seconds) })
		if pending != nil {
			select {
			case result := <-pending:
				if err := check(result); err != nil {
					return err
				}
			case <-time.After(time.Until(start.Add(mixedWindow))):
				return fmt.Errorf("verification more than one window behind at %ds", offset)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		pending = current
	}
	if pending != nil {
		return check(<-pending)
	}
	return nil
}

type mixedBudget struct {
	recorder                *trace.FlightRecorder
	soak                    bool
	violations, consecutive int
}

// A short look back captures scheduler stalls that have ended by verification.
func (b *mixedBudget) snapshot(end int) error {
	if b.recorder == nil || b.violations >= 3 {
		return nil
	}
	file, err := os.OpenFile(fmt.Sprintf("/diagnostics/generator-%d.trace", end), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = b.recorder.WriteTo(file)
	return errors.Join(err, file.Close())
}

func (b *mixedBudget) observe(stopped [3]bool) error {
	if stopped == [3]bool{} {
		b.consecutive = 0
		return nil
	}
	b.violations++
	b.consecutive++
	fmt.Printf("budget_violation telemetry=%t command=%t status=%t consecutive=%d\n", stopped[0], stopped[1], stopped[2], b.consecutive)
	if !b.soak {
		return b.result()
	}
	return nil
}

func (b *mixedBudget) result() error {
	if b.violations > 0 {
		return fmt.Errorf("mixed rate, gateway or latency budget exceeded in %d windows", b.violations)
	}
	return nil
}

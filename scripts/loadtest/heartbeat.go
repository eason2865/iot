package main

import (
	"context"
	"log"
	"os"
	"time"
)

// Use a local monotonic timer. The generator and the resource sampler can
// have different wall clocks. Only a successful resource check advances it.
func guardHeartbeat(ctx context.Context, path string, period, limit time.Duration, stop func()) {
	tick := time.NewTicker(period)
	defer tick.Stop()
	last := time.Now()
	var previous string
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			data, err := os.ReadFile(path)
			if err == nil && len(data) > 0 && string(data) != previous {
				previous = string(data)
				last = time.Now()
			}
			if time.Since(last) >= limit {
				stop()
				return
			}
		}
	}
}

func startGuard(ctx context.Context) {
	if path := os.Getenv("CAPACITY_HEARTBEAT"); path != "" {
		go guardHeartbeat(ctx, path, 2*time.Second, 45*time.Second, func() { log.Fatal("resource sampler heartbeat lost") })
	}
}

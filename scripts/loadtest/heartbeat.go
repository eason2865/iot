package main

import (
	"context"
	"log"
	"os"
	"strconv"
	"strings"
	"time"
)

// sampling.sh also updates sample.stats on failure. Only the second field
// (successful checks) can renew the generator's resource watchdog.
func successfulChecks(data []byte) uint64 {
	fields := strings.Fields(string(data))
	if len(fields) != 5 {
		return 0
	}
	count, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0
	}
	return count
}

// The timestamp delivered by the ticker is the scheduled wakeup. Measure
// before reading the sampler file so this read cannot inflate the lag.
func logWakeupLag(logger *log.Logger, scheduled, now time.Time) {
	if lag := now.Sub(scheduled); lag > time.Second {
		logger.Printf("generator_wakeup_lag epoch_ms=%d lag_ms=%.2f", now.UnixMilli(), float64(lag)/float64(time.Millisecond))
	}
}

// Use a local monotonic timer. The generator and the resource sampler can
// have different wall clocks. Only a successful resource check advances it.
func guardHeartbeat(ctx context.Context, path string, period, limit time.Duration, stop func()) {
	tick := time.NewTicker(period)
	defer tick.Stop()
	last := time.Now()
	var previous uint64
	for {
		select {
		case <-ctx.Done():
			return
		case scheduled := <-tick.C:
			logWakeupLag(log.Default(), scheduled, time.Now())
			data, err := os.ReadFile(path)
			if count := successfulChecks(data); err == nil && count > previous {
				previous = count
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

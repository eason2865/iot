package main

import (
	"fmt"
	"os"
	"runtime/metrics"
	"strings"
	"time"
)

// Runtime counters describe the generator process, not an individual stream.
// Read cumulative counters without stopping the process or resetting them.
func generatorCounters(end int) {
	samples := []metrics.Sample{
		{Name: "/sched/latencies:seconds"},
		{Name: "/sched/pauses/total/gc:seconds"},
		{Name: "/gc/heap/live:bytes"},
		{Name: "/memory/classes/heap/stacks:bytes"},
		{Name: "/gc/limiter/last-enabled:gc-cycle"},
	}
	metrics.Read(samples)
	fmt.Printf("generator_sample active_s=%d epoch_ms=%d live_bytes=%d stack_bytes=%d gc_limiter_cycle=%d\n",
		end, time.Now().UnixMilli(), samples[2].Value.Uint64(), samples[3].Value.Uint64(), samples[4].Value.Uint64())
	for _, sample := range samples {
		if sample.Value.Kind() != metrics.KindFloat64Histogram {
			continue
		}
		hist := sample.Value.Float64Histogram()
		var total, slow, verySlow uint64
		for i, count := range hist.Counts {
			total += count
			if hist.Buckets[i] >= 0.001 {
				slow += count
			}
			if hist.Buckets[i] >= 0.010 {
				verySlow += count
			}
		}
		fmt.Printf("generator_runtime active_s=%d metric=%s total=%d bucket_ge_1ms=%d bucket_ge_10ms=%d\n", end, sample.Name, total, slow, verySlow)
	}
	if data, err := os.ReadFile("/sys/fs/cgroup/cpu.stat"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "nr_throttled ") || strings.HasPrefix(line, "throttled_usec ") {
				fmt.Printf("generator_cpu active_s=%d %s\n", end, strings.Replace(line, " ", "=", 1))
			}
		}
	}
}

// Disjoint buckets measured from planned send time, including delayed
// senders that were never accepted by the platform.
func scheduleHistogram(offers []offer) [6]int {
	var buckets [6]int
	for _, o := range offers {
		switch {
		case o.lag <= time.Millisecond:
			buckets[0]++
		case o.lag <= 2*time.Millisecond:
			buckets[1]++
		case o.lag <= 5*time.Millisecond:
			buckets[2]++
		case o.lag <= 10*time.Millisecond:
			buckets[3]++
		case o.lag <= 50*time.Millisecond:
			buckets[4]++
		default:
			buckets[5]++
		}
	}
	return buckets
}

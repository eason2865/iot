package main

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime/metrics"
	"strconv"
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
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/sched/goroutines:goroutines"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
	}
	metrics.Read(samples)
	// This is the memory tracked by GOMEMLIMIT, including stacks and runtime metadata.
	goBytes := samples[5].Value.Uint64() - samples[6].Value.Uint64()
	fmt.Printf("generator_sample active_s=%d epoch_ms=%d live_bytes=%d stack_bytes=%d gc_limiter_cycle=%d go_bytes=%d goroutines=%d gc_cycles=%d gc_cpu_s=%.6f%s\n",
		end, time.Now().UnixMilli(), samples[2].Value.Uint64(), samples[3].Value.Uint64(), samples[4].Value.Uint64(),
		goBytes, samples[7].Value.Uint64(), samples[8].Value.Uint64(), samples[9].Value.Float64(), generatorPressure("/sys/fs/cgroup"))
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

// These cgroup v2 files are optional. Missing counters must not look like zero
// pressure, and the PSI "full" line must not be added to the "some" total.
func generatorPressure(dir string) string {
	read := func(file string) string {
		data, err := os.ReadFile(filepath.Join(dir, file))
		if err != nil {
			return ""
		}
		return string(data)
	}
	var fields strings.Builder
	add := func(key, raw string) {
		if n, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64); err == nil {
			fmt.Fprintf(&fields, " %s=%d", key, n)
		}
	}
	add("swap_bytes", read("memory.swap.current"))
	for line := range strings.Lines(read("memory.stat")) {
		if raw, ok := strings.CutPrefix(line, "pgmajfault "); ok {
			add("pgmajfault", raw)
			break
		}
	}
	for _, resource := range []string{"cpu", "io", "memory"} {
		for line := range strings.Lines(read(resource + ".pressure")) {
			if strings.HasPrefix(line, "some ") {
				_, raw, _ := strings.Cut(line, " total=")
				add(resource+"_some_us", raw)
				break
			}
		}
	}
	return fields.String()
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

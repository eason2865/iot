package main

import (
	"fmt"
	"slices"
	"time"
)

type distribution struct{ sorted []time.Duration }

func summarize(values []time.Duration) distribution {
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	return distribution{sorted: sorted}
}

func (d distribution) quantile(percent int) float64 {
	samples := d.sorted
	if len(samples) == 0 {
		return 0
	}
	return float64(samples[(len(samples)*percent-1)/100]) / float64(time.Millisecond)
}

func (d distribution) report(kind string, n int) {
	fmt.Printf("%s target=%d count=%d p50_ms=%.2f p95_ms=%.2f p99_ms=%.2f\n", kind, n, len(d.sorted), d.quantile(50), d.quantile(95), d.quantile(99))
}

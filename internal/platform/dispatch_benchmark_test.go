package platform

import (
	"slices"
	"strconv"
	"testing"
	"time"
)

// Exercise the actual claim, including the row update and the client round trip.
// Reset the winning lease outside the timer to keep each queue shape constant.
func BenchmarkDispatchClaim(b *testing.B) {
	for _, tc := range []struct {
		name                   string
		depth, deferred, first int
		blockHeads             bool
	}{
		{"one_per_device", 1, 0, 1, false},
		{"ten_per_device", 10, 0, 1, false},
		{"backoff_90_percent", 1, 45000, 45001, false},
		{"all_heads_backing_off", 10, 0, 0, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			s := isolatedPostgresStore(b)
			ctx := b.Context()
			_, err := s.db.ExecContext(ctx, `INSERT INTO commands(id,tenant_id,device_id,status,created_at,next_dispatch_at,expires_at)
SELECT i::text,'t',((i-1)/$1::int)::text,'created',
 now()-(50000-i)*interval '1 millisecond',
 CASE WHEN i<=$2 OR ($3 AND (i-1)%$1=0) THEN now()+interval '1 hour' ELSE now() END,
 now()+interval '2 hours' FROM generate_series(1,50000) i`, tc.depth, tc.deferred, tc.blockHeads)
			if err != nil {
				b.Fatal(err)
			}
			if _, err = s.db.ExecContext(ctx, "ANALYZE commands"); err != nil {
				b.Fatal(err)
			}
			var samples []time.Duration
			for b.Loop() {
				start := time.Now()
				rows, err := s.ClaimCommandsForDispatchContext(ctx, 1, time.Minute)
				elapsed := time.Since(start)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				if tc.first == 0 {
					if len(rows) != 0 {
						b.Fatalf("blocked head was bypassed: %v", rows)
					}
				} else {
					if len(rows) != 1 || rows[0].ID != strconv.Itoa(tc.first) {
						b.Fatalf("unexpected claim: %v", rows)
					}
					if _, err = s.db.ExecContext(ctx, "UPDATE commands SET dispatch_attempts=0,dispatch_lease_until=NULL WHERE id=$1", rows[0].ID); err != nil {
						b.Fatal(err)
					}
				}
				samples = append(samples, elapsed)
				b.StartTimer()
			}
			slices.Sort(samples)
			mid := len(samples) / 2
			median := (samples[(len(samples)-1)/2] + samples[mid]) / 2
			b.ReportMetric(float64(median)/float64(time.Millisecond), "ms/p50")
		})
	}
}

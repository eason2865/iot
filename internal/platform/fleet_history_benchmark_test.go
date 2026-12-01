package platform

import (
	"fmt"
	"testing"
	"time"
)

// BenchmarkFleetHistory30Days seeds an isolated schema once, outside the
// measurement. Both sub-benchmarks exercise the same path as the chart and CSV.
func BenchmarkFleetHistory30Days(b *testing.B) {
	store := isolatedPostgresStore(b)
	ctx := b.Context()
	const devices = 50
	const perDevice = 30 * 24 * 60
	from := time.Now().Add(-31 * 24 * time.Hour).UTC().Truncate(time.Second)
	to := from.Add(30 * 24 * time.Hour)
	_, err := store.db.ExecContext(ctx, `INSERT INTO devices (tenant_id,device_id,product_id,secret_hash,model_version)
		SELECT 't', 'battery-' || n, 'energy-storage', '', 1 FROM generate_series(1,$1::int) n`, devices)
	if err != nil {
		b.Fatal(err)
	}
	// Insert in time order across devices, as a fleet reporting concurrently would.
	_, err = store.db.ExecContext(ctx, `INSERT INTO telemetry_records
		(tenant_id,device_id,msg_id,ts,type,version,payload,received_at,tdengine_written)
		SELECT 't', 'battery-' || (n % $1::int + 1), n::text, $3::bigint + (n/$1::int)*60000::bigint, 'telemetry','v1',
		jsonb_build_object('soc', n % 101, 'activePowerKw', n % 2000), $4::timestamptz + (n/$1::int)*interval '1 minute', true
		FROM generate_series(0,$2::int-1) n`, devices, devices*perDevice, from.UnixMilli(), from)
	if err != nil {
		b.Fatal(err)
	}
	if _, err = store.db.ExecContext(ctx, "ANALYZE telemetry_records"); err != nil {
		b.Fatal(err)
	}
	var disk int64
	if err := store.db.QueryRowContext(ctx, "SELECT pg_total_relation_size('telemetry_records')").Scan(&disk); err != nil {
		b.Fatal(err)
	}
	b.Logf("%d rows including indexes: %.1f MiB", devices*perDevice, float64(disk)/(1<<20))
	for _, clock := range []string{"event", "received"} {
		b.Run(clock, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				points, _, err := store.FleetHistory(ctx, "t", fmt.Sprintf("battery-%d", i%devices+1), "soc", from, to, clock == "received")
				if err != nil {
					b.Fatal(err)
				}
				count := 0
				for _, p := range points {
					count += p.Count
				}
				if count != perDevice || len(points) > 240 {
					b.Fatalf("got %d samples in %d buckets", count, len(points))
				}
			}
		})
	}
}

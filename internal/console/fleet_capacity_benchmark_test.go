package console

import (
	"bytes"
	"context"
	"database/sql"
	"flag"
	"fmt"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"

	"iot/internal/contracts"
	"iot/internal/device"
	insight "iot/internal/insights/domain"
	"iot/internal/pgstore"
	pb "iot/proto/core/v1"
)

var fleetDevices = flag.Int("fleet-devices", 50, "devices in the 30-day PostgreSQL benchmark (1..2315)")

const perDevice = 30 * 24 * 60

func seedCapacityBenchmark(b *testing.B, capacityDevices int) (*pgstore.PostgresStore, *sql.DB, time.Time, time.Time) {
	b.Helper()
	if capacityDevices < 1 || capacityDevices > 2315 {
		b.Fatal("fleet-devices must be in 1..2315")
	}
	db, dsn := isolatedConsoleDB(b)
	store, err := pgstore.OpenPostgresStore(dsn, time.Minute, true)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { store.Close() })
	ctx := b.Context()
	if _, err := store.CreateTenantContext(ctx, device.Tenant{ID: "t", Name: "benchmark"}); err != nil {
		b.Fatal(err)
	}
	from := time.Now().Add(-30 * 24 * time.Hour).UTC().Truncate(time.Second)
	to := from.Add(30 * 24 * time.Hour)
	_, err = db.ExecContext(ctx, `INSERT INTO devices (tenant_id,device_id,product_id,secret_hash,model_version)
		SELECT 't', 'battery-' || n, 'energy-storage', 'benchmark-only', 1 FROM generate_series(1,$1::int) n`, capacityDevices)
	if err != nil {
		b.Fatal(err)
	}
	// Insert in time order across devices, as a fleet reporting concurrently would.
	for first := 0; first < capacityDevices*perDevice; first += 100000 {
		_, err = db.ExecContext(ctx, `INSERT INTO telemetry_records
		(tenant_id,device_id,msg_id,ts,type,version,payload,received_at,tdengine_written)
		SELECT 't', 'battery-' || (n % $1::int + 1), n::text, $3::bigint + (n/$1::int)*60000::bigint, 'telemetry','v1',
		jsonb_build_object('soc', n % 101, 'activePowerKw', n % 2000), $4::timestamptz + (n/$1::int)*interval '1 minute', true
		FROM generate_series($5::int,$2::int-1) n`, capacityDevices, min(capacityDevices*perDevice, first+100000), from.UnixMilli(), from, first)
		if err != nil {
			b.Fatal(err)
		}
	}
	if _, err = db.ExecContext(ctx, "ANALYZE telemetry_records; ANALYZE telemetry_minutes"); err != nil {
		b.Fatal(err)
	}
	var disk int64
	if err := db.QueryRowContext(ctx, "SELECT sum(pg_total_relation_size(relid))::bigint + pg_total_relation_size('telemetry_receipts') + pg_total_relation_size('telemetry_minutes') FROM pg_partition_tree('telemetry_records') WHERE isleaf").Scan(&disk); err != nil {
		b.Fatal(err)
	}
	b.Logf("%d rows including indexes: %.1f MiB", capacityDevices*perDevice, float64(disk)/(1<<20))
	return store, db, from, to
}

func BenchmarkFleetHistory30Days(b *testing.B) {
	capacityDevices := *fleetDevices
	store, _, from, to := seedCapacityBenchmark(b, capacityDevices)
	ctx := b.Context()
	for _, clock := range []string{"event", "received"} {
		b.Run(clock, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				points, _, err := store.FleetHistory(ctx, "t", fmt.Sprintf("battery-%d", i%capacityDevices+1), "soc", from, to, clock == "received")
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

// Each round overlaps four independent reads. A separate producer admits a
// sample on each tick and checks visibility by identity from a second connection.
func BenchmarkFleetMixedLoad(b *testing.B) {
	capacityDevices := *fleetDevices
	store, db, _, _ := seedCapacityBenchmark(b, capacityDevices)
	conn := testCoreConnection(b, store)
	g := gateway{fleet: pb.NewFleetServiceClient(conn), core: pb.NewCoreServiceClient(conn)}
	size := func() (table, indexes int64) {
		b.Helper()
		if err := db.QueryRow("SELECT sum(pg_table_size(relid))::bigint,sum(pg_indexes_size(relid))::bigint FROM (SELECT relid FROM pg_partition_tree('telemetry_records') WHERE isleaf UNION ALL SELECT 'telemetry_receipts'::regclass UNION ALL SELECT 'telemetry_minutes'::regclass) t").Scan(&table, &indexes); err != nil {
			b.Fatal(err)
		}
		return
	}
	table, indexes := size()
	var forecast, overview, chart, csv, admission, visibility []time.Duration
	actor := person{account: account{Access: Access{Tenants: map[string]Grant{"t": {Permissions: []string{"history:export"}}}}}}
	reader := context.WithValue(b.Context(), personKey{}, actor)
	readHistory := func(i int, format string) error {
		end := time.Now().UTC()
		span := 31 * 24 * time.Hour
		q := url.Values{"metric": {"soc"}, "from": {end.Add(-span).Format(time.RFC3339Nano)}, "to": {end.Format(time.RFC3339Nano)}, "format": {format}}
		r := httptest.NewRequestWithContext(reader, "GET", "/history?"+q.Encode(), nil)
		r.SetPathValue("tenant", "t")
		r.SetPathValue("device", fmt.Sprintf("battery-%d", i%capacityDevices+1))
		w := httptest.NewRecorder()
		g.fleetHistory(w, r)
		if w.Code != 200 {
			return fmt.Errorf("history %s: %d %s", format, w.Code, w.Body)
		}
		if format == "csv" && !bytes.HasPrefix(w.Body.Bytes(), []byte("timestamp_utc,metric,unit,average,samples\n")) {
			return fmt.Errorf("missing CSV header")
		}
		return nil
	}
	measure := func(name string, samples *[]time.Duration, work func() error) error {
		start := time.Now()
		if err := work(); err != nil {
			return fmt.Errorf("%s after %s: %w", name, time.Since(start), err)
		}
		*samples = append(*samples, time.Since(start))
		return nil
	}
	ctx, stop := context.WithCancel(b.Context())
	defer stop()
	var writer errgroup.Group
	b.ResetTimer()
	writer.Go(func() error {
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for i := 0; ; i++ {
			at := time.Now()
			env := contracts.Envelope{TenantID: "t", DeviceID: fmt.Sprintf("battery-%d", i%capacityDevices+1), MsgID: fmt.Sprintf("live-%d", i), Ts: at.UnixMilli(), Type: "telemetry", Version: "v1", Payload: []byte(`{"soc":50}`)}
			if _, err := store.RecordTelemetryContext(b.Context(), env); err != nil {
				return err
			}
			admission = append(admission, time.Since(at))
			var found bool
			if err := db.QueryRowContext(b.Context(), `SELECT EXISTS(SELECT 1 FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2 AND msg_id=$3)`, env.TenantID, env.DeviceID, env.MsgID).Scan(&found); err != nil {
				return err
			}
			if !found {
				return fmt.Errorf("missing committed sample %s", env.MsgID)
			}
			visibility = append(visibility, time.Since(at))
			select {
			case <-ctx.Done():
				return nil
			case <-tick.C:
			}
		}
	})
	for i := 0; b.Loop(); i++ {
		var round errgroup.Group
		round.Go(func() error {
			return measure("overview", &overview, func() error {
				o, err := g.core.GetTenantOverview(ctx, &pb.TenantOverviewRequest{TenantId: "t"})
				if err == nil && o.GetDeviceCount() != int64(capacityDevices) {
					return fmt.Errorf("unexpected device count %d", o.GetDeviceCount())
				}
				return err
			})
		})
		round.Go(func() error { return measure("chart", &chart, func() error { return readHistory(i, "") }) })
		round.Go(func() error { return measure("csv", &csv, func() error { return readHistory(i, "csv") }) })
		round.Go(func() error {
			return measure("forecast", &forecast, func() error {
				end := time.Now().UTC()
				_, err := store.InsightSeries(ctx, insight.Key{Tenant: "t", Device: fmt.Sprintf("battery-%d", i%capacityDevices+1), Metric: "soc"}, end.Add(-31*24*time.Hour), end, end, time.Hour)
				return err
			})
		})
		if err := round.Wait(); err != nil {
			stop()
			if writeErr := writer.Wait(); writeErr != nil {
				b.Errorf("producer: %v", writeErr)
			}
			b.Fatalf("round %d: %v", i+1, err)
		}
	}
	stop()
	if err := writer.Wait(); err != nil {
		b.Fatal(err)
	}
	b.StopTimer()
	report := func(name string, durations []time.Duration) {
		slices.Sort(durations)
		rank := (95*len(durations) + 99) / 100
		p95 := durations[rank-1]
		b.ReportMetric(float64(p95)/float64(time.Millisecond), name+"-p95-ms")
	}
	report("forecast-read", forecast)
	report("overview", overview)
	report("chart", chart)
	report("csv", csv)
	report("visible", visibility)
	report("admission", admission)
	endTable, endIndexes := size()
	b.ReportMetric(float64(endTable-table), "table-growth-B")
	b.ReportMetric(float64(endIndexes-indexes), "index-growth-B")
	b.ReportMetric(float64(len(visibility)), "samples-written")
}

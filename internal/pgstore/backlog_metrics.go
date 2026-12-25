package pgstore

import (
	"context"
	"database/sql"
	"log"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	alarmpg "iot/internal/alarm/postgres"
	"iot/internal/instrument"
	"iot/internal/notification"
	otapg "iot/internal/ota/postgres"
	"iot/internal/runtimeconfig"
	telemetrypg "iot/internal/telemetry/postgres"
)

// AttachMetrics is called once, before serving requests or starting workers.
func (s *PostgresStore) AttachMetrics(metrics *instrument.Metrics) {
	metrics.RegisterPool(s.db, "business")
	s.metrics = metrics
}

type BacklogMetrics struct {
	objects, samples, batchSeconds, netDueDay   prometheus.Gauge
	rawDays                                     int
	overflow, overdue, archiveFailed, storageUp prometheus.Gauge
	storage                                     *prometheus.GaugeVec
	verifiedAt                                  prometheus.Gauge
	size, age                                   *prometheus.GaugeVec
	online, active, up, sampledAt               prometheus.Gauge
}

func NewBacklogMetrics(m *instrument.Metrics) BacklogMetrics {
	b := BacklogMetrics{
		objects:       prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_telemetry_archive_objects", Help: "Cumulative verified archive objects."}),
		samples:       prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_telemetry_archive_samples", Help: "Cumulative samples evicted after archive verification."}),
		batchSeconds:  prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_telemetry_archive_batch_seconds", Help: "Duration of the latest nonempty archive batch through eviction, excluding commit."}),
		netDueDay:     prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_telemetry_archive_net_due_24h", Help: "Samples aging past retention minus verified evictions over 24 hours at the last completed job."}),
		rawDays:       runtimeconfig.Int("TELEMETRY_ARCHIVE_RAW_DAYS", 0),
		overflow:      prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_telemetry_overflow_records", Help: "Rows in the default receipt partition, capped at 10001."}),
		overdue:       prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_telemetry_archive_overdue_seconds", Help: "Age past the raw retention target of the oldest eligible sample, zero when suspended."}),
		archiveFailed: prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_telemetry_archive_failed", Help: "Whether the latest completed archive run failed, zero when suspended."}),
		storageUp:     prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_telemetry_storage_sample_up", Help: "Whether the latest storage snapshot succeeded."}),
		storage:       prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "iot_telemetry_storage_bytes", Help: "PostgreSQL raw, receipt and rejection table sizes including indexes, or verified compressed archive bytes."}, []string{"store"}),
		verifiedAt:    prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_telemetry_archive_timestamp_seconds", Help: "Latest catalogued archive timestamp, zero before first export."}),
		size:          prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "iot_backlog_records", Help: "Outstanding records per queue (database-wide)."}, []string{"queue"}),
		age:           prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "iot_backlog_oldest_seconds", Help: "Age of the oldest outstanding record, zero for an empty queue."}, []string{"queue"}),
		online:        prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_devices_online", Help: "Active devices with a current online state."}),
		active:        prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_devices_active", Help: "Active devices with credentials."}),
		sampledAt:     prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_backlog_snapshot_timestamp_seconds", Help: "Database time of the latest successful snapshot."}),
		up:            prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_backlog_sample_up", Help: "Whether the latest PostgreSQL backlog snapshot succeeded."}),
	}
	m.Registry().MustRegister(b.objects, b.samples, b.batchSeconds, b.netDueDay, b.overflow, b.overdue, b.archiveFailed, b.storageUp, b.storage, b.verifiedAt, b.size, b.age, b.online, b.active, b.up, b.sampledAt)
	return b
}

// Each Core replica publishes a database-wide snapshot. Compare ratios
// only within one instance and select by database snapshot time. A slow snapshot cannot tie up HTTP scrape or readiness handlers.
func (s *PostgresStore) MonitorBacklog(ctx context.Context) {
	b := NewBacklogMetrics(s.metrics)
	for ctx.Err() == nil {
		op, cancel := postgresOperationContext(ctx)
		err := b.Sample(op, s)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Printf("backlog snapshot unavailable: %v", err)
		}
		op, cancel = postgresOperationContext(ctx)
		if err := b.sampleStorage(op, s.db); err != nil && ctx.Err() == nil {
			log.Printf("telemetry storage snapshot unavailable: %v", err)
		}
		cancel()
		select {
		case <-ctx.Done():
			return
		case <-time.After(30 * time.Second):
		}
	}
}

func (b BacklogMetrics) sampleStorage(ctx context.Context, db *sql.DB) error {
	s, err := telemetrypg.Storage(ctx, db, b.rawDays)
	if err != nil {
		b.storageUp.Set(0)
		return err
	}
	b.storage.WithLabelValues("records").Set(s.RawBytes)
	b.storage.WithLabelValues("receipts").Set(s.ReceiptBytes)
	b.storage.WithLabelValues("rejections").Set(s.RejectionBytes)
	b.storage.WithLabelValues("archives").Set(s.ArchiveBytes)
	b.verifiedAt.Set(s.VerifiedAt)
	b.objects.Set(s.ArchiveObjects)
	b.samples.Set(s.ArchiveSamples)
	b.batchSeconds.Set(s.BatchSeconds)
	b.netDueDay.Set(s.NetDueDay)
	b.overflow.Set(s.OverflowRows)
	b.overdue.Set(s.OverdueSeconds)
	b.archiveFailed.Set(s.ArchiveFailed)
	b.storageUp.Set(1)
	return nil
}

func (b BacklogMetrics) Sample(ctx context.Context, s *PostgresStore) (err error) {
	defer func() {
		if err != nil {
			b.up.Set(0)
			b.size.Reset()
			b.age.Reset()
		}
	}()

	const query = `WITH deliveries AS (` + notification.BacklogSQL + ` ), queues(name,records,oldest_seconds) AS (
 ` + telemetrypg.BacklogSQL + `
 UNION ALL ` + alarmpg.OfflineBacklogSQL + `
 UNION ALL ` + otapg.NotificationBacklogSQL + `
 UNION ALL SELECT 'command',count(*),greatest(0,extract(epoch from now()-min(created_at))) FROM commands WHERE status IN ('created','published')
 UNION ALL SELECT 'webhook',count(*),greatest(0,extract(epoch from now()-min(created_at))) FROM deliveries WHERE NOT exhausted
 UNION ALL SELECT 'webhook_exhausted',count(*),greatest(0,extract(epoch from now()-min(created_at))) FROM deliveries WHERE exhausted
 ), devices_summary AS (
 SELECT count(*) active,count(*) FILTER(WHERE st.connected AND st.last_seen_at>=now()-$1::interval) online
 FROM devices d LEFT JOIN device_state st USING(tenant_id,device_id) WHERE d.lifecycle='active' AND d.secret_hash<>''
 ) SELECT q.name,q.records,q.oldest_seconds,d.active,d.online,extract(epoch from statement_timestamp()) FROM queues q CROSS JOIN devices_summary d`
	rows, err := s.db.QueryContext(ctx, query, s.ttl.String())
	if err != nil {
		return err
	}
	defer rows.Close()
	type sample struct {
		name           string
		count, seconds float64
	}
	var samples []sample
	var active, online, sampledAt float64
	for rows.Next() {
		var v sample
		if err = rows.Scan(&v.name, &v.count, &v.seconds, &active, &online, &sampledAt); err != nil {
			return err
		}
		samples = append(samples, v)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	b.active.Set(active)
	b.online.Set(online)
	for _, v := range samples {
		b.size.WithLabelValues(v.name).Set(v.count)
		b.age.WithLabelValues(v.name).Set(v.seconds)
	}
	b.sampledAt.Set(sampledAt)
	b.up.Set(1)
	return nil
}

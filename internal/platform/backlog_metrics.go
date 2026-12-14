package platform

import (
	"context"
	"database/sql"
	"log"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"iot/internal/alarm"
	"iot/internal/ota"
)

func (m *Metrics) RegisterPool(db *sql.DB, name string) {
	m.registry.MustRegister(collectors.NewDBStatsCollector(db, name))
}

// AttachMetrics is called once, before serving requests or starting workers.
func (s *PostgresStore) AttachMetrics(metrics *Metrics) {
	metrics.RegisterPool(s.db, "business")
	s.metrics = metrics
}

type backlogMetrics struct {
	size, age          *prometheus.GaugeVec
	online, active, up prometheus.Gauge
}

func newBacklogMetrics(m *Metrics) backlogMetrics {
	b := backlogMetrics{
		size:   prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "iot_backlog_records", Help: "Outstanding records per queue (database-wide)."}, []string{"queue"}),
		age:    prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "iot_backlog_oldest_seconds", Help: "Age of the oldest outstanding record, zero for an empty queue."}, []string{"queue"}),
		online: prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_devices_online", Help: "Active devices with a current online state."}),
		active: prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_devices_active", Help: "Active devices with credentials."}),
		up:     prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_backlog_sample_up", Help: "Whether the latest PostgreSQL backlog snapshot succeeded."}),
	}
	m.registry.MustRegister(b.size, b.age, b.online, b.active, b.up)
	return b
}

// Each Core replica publishes a database-wide snapshot. Use max across
// replicas. A slow snapshot cannot tie up HTTP scrape or readiness handlers.
func (s *PostgresStore) MonitorBacklog(ctx context.Context) {
	b := newBacklogMetrics(s.metrics)
	for ctx.Err() == nil {
		op, cancel := postgresOperationContext(ctx)
		err := b.sample(op, s)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Printf("backlog snapshot unavailable: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(30 * time.Second):
		}
	}
}

func (b backlogMetrics) sample(ctx context.Context, s *PostgresStore) (err error) {
	defer func() {
		if err != nil {
			b.up.Set(0)
			b.size.Reset()
			b.age.Reset()
		}
	}()

	const query = `WITH deliveries AS (
 SELECT o.created_at, o.attempts>=8 AND o.available_at<=now() AS exhausted
 FROM fleet_webhook_outbox o JOIN fleet_webhook_destinations d USING(tenant_id)
 WHERE o.sent_at IS NULL
 ), queues(name,records,oldest_seconds) AS (
 SELECT 'tdengine',count(*),greatest(0,extract(epoch from now()-min(received_at))) FROM telemetry_records WHERE NOT tdengine_written AND tdengine_rejection IS NULL
 UNION ALL SELECT 'tdengine_rejected',count(*),greatest(0,extract(epoch from now()-min(received_at))) FROM telemetry_records WHERE tdengine_rejection IS NOT NULL
 UNION ALL ` + alarm.OfflineBacklogSQL + `
 UNION ALL ` + ota.NotificationBacklogSQL + `
 UNION ALL SELECT 'command',count(*),greatest(0,extract(epoch from now()-min(created_at))) FROM commands WHERE status IN ('created','published')
 UNION ALL SELECT 'webhook',count(*),greatest(0,extract(epoch from now()-min(created_at))) FROM deliveries WHERE NOT exhausted
 UNION ALL SELECT 'webhook_exhausted',count(*),greatest(0,extract(epoch from now()-min(created_at))) FROM deliveries WHERE exhausted
 ), devices_summary AS (
 SELECT count(*) active,count(*) FILTER(WHERE st.connected AND st.last_seen_at>=now()-$1::interval) online
 FROM devices d LEFT JOIN device_state st USING(tenant_id,device_id) WHERE d.lifecycle='active' AND d.secret_hash<>''
 ) SELECT q.name,q.records,q.oldest_seconds,d.active,d.online FROM queues q CROSS JOIN devices_summary d`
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
	var active, online float64
	for rows.Next() {
		var v sample
		if err = rows.Scan(&v.name, &v.count, &v.seconds, &active, &online); err != nil {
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
	b.up.Set(1)
	return nil
}

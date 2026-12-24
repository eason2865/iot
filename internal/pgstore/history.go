package pgstore

import (
	"context"
	"time"

	insight "iot/internal/insights/domain"
	"iot/internal/telemetry"
)

type HistoryReader interface {
	Series(context.Context, string, string, string, time.Time, time.Time, time.Time, time.Duration) ([]telemetry.Point, error)
	Vehicle(context.Context, string, string, time.Time, time.Time, []string, func(insight.VehicleSample)) error
}

// AttachHistory is called once at Core startup. Only the Worker owns schema creation.
func (s *PostgresStore) AttachHistory(w HistoryReader) { s.history = w }

// Never splice partial TDengine writes into live results. During backlog use the
// transactional source when it covers the window, otherwise signal incompleteness.
func (s *PostgresStore) historyReady(ctx context.Context, tenant, device string, from, to time.Time) (bool, error) {
	if s.history == nil {
		return false, nil
	}
	var pending bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2 AND ts>=$3 AND ts<$4 AND NOT tdengine_written)`, tenant, device, from.UnixMilli(), to.UnixMilli()).Scan(&pending)
	return !pending, err
}

package pgstore

import (
	"context"
	"time"

	insight "iot/internal/insights/domain"
	"iot/internal/telemetry"
	telemetrypg "iot/internal/telemetry/postgres"
)

type HistoryReader interface {
	Series(context.Context, string, string, string, time.Time, time.Time, time.Time, time.Duration) ([]telemetry.Point, error)
	Vehicle(context.Context, string, string, time.Time, time.Time, []string, func(insight.VehicleSample)) error
}

// AttachHistory is called once at Core startup. Only the Worker owns schema creation.
func (s *PostgresStore) AttachHistory(w HistoryReader) { s.history = w }

type historyWindow struct {
	tenant, device string
	from, to       time.Time
	received       bool
}

// read never mixes streamed TDengine results with a fallback. Check raw
// coverage after reading so eviction cannot turn a partial history into success.
func (w historyWindow) read(ctx context.Context, s *PostgresStore, series func() (bool, error), raw func() error) error {
	if !w.received && s.history != nil {
		var pending bool
		err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2 AND ts>=$3 AND ts<$4 AND NOT tdengine_written)`, w.tenant, w.device, w.from.UnixMilli(), w.to.UnixMilli()).Scan(&pending)
		if err != nil {
			return err
		}
		if !pending {
			started, err := series()
			if err == nil || started || ctx.Err() != nil {
				return err
			}
		}
	}
	if err := raw(); err != nil {
		return err
	}
	return telemetrypg.CheckRawCoverage(ctx, s.db, w.tenant, w.device, w.from, w.to, w.received)
}

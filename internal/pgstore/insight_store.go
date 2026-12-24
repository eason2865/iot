package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"iot/internal/contracts"
	telemetrypg "iot/internal/telemetry/postgres"
	pb "iot/proto/core/v1"
)

func (s *PostgresStore) InsightProfile(ctx context.Context, k *pb.InsightKey) (*pb.InsightProfile, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, "SELECT settings FROM insight_profiles WHERE tenant_id=$1 AND device_id=$2 AND metric=$3", k.Tenant, k.Device, k.Metric).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	p := new(pb.InsightProfile)
	return p, protojson.Unmarshal(raw, p)
}

func (s *PostgresStore) SaveInsightProfile(ctx context.Context, k *pb.InsightKey, p *pb.InsightProfile) error {
	raw, err := protojson.Marshal(p)
	if err != nil {
		return err
	}
	const query = `WITH changed AS (
 UPDATE insight_profiles SET revision=$4,settings=$5 WHERE tenant_id=$1 AND device_id=$2 AND metric=$3 AND revision=$4::integer-1 RETURNING 1
 ), added AS (INSERT INTO insight_profiles(tenant_id,device_id,metric,revision,settings)
 SELECT $1,$2,$3,$4,$5 WHERE $4::integer=1 ON CONFLICT DO NOTHING RETURNING 1)
 SELECT EXISTS(SELECT FROM changed UNION ALL SELECT FROM added)`
	var ok bool
	if err = s.db.QueryRowContext(ctx, query, k.Tenant, k.Device, k.Metric, p.Revision, string(raw)).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return contracts.ErrConfigConflict
	}
	return nil
}

func (s *PostgresStore) InsightRecent(ctx context.Context, k *pb.InsightKey) ([]*pb.InsightRunSummary, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT id,target_date::text,created_at FROM insight_runs WHERE tenant_id=$1 AND device_id=$2 AND metric=$3 ORDER BY created_at DESC,id DESC LIMIT 30", k.Tenant, k.Device, k.Metric)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*pb.InsightRunSummary
	for rows.Next() {
		item := new(pb.InsightRunSummary)
		var created time.Time
		if err := rows.Scan(&item.Id, &item.Date, &created); err != nil {
			return nil, err
		}
		item.CreatedAt = created.UTC().Format(time.RFC3339Nano)
		result = append(result, item)
	}
	return result, rows.Err()
}

func (s *PostgresStore) InsightRun(ctx context.Context, k *pb.InsightKey, id string) (*pb.InsightRun, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, "SELECT snapshot FROM insight_runs WHERE tenant_id=$1 AND device_id=$2 AND metric=$3 AND id=$4", k.Tenant, k.Device, k.Metric, id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, contracts.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	run := new(pb.InsightRun)
	return run, protojson.Unmarshal(raw, run)
}

func (s *PostgresStore) SaveInsightRun(ctx context.Context, k *pb.InsightKey, run *pb.InsightRun) error {
	raw, err := protojson.Marshal(run)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO insight_runs(tenant_id,device_id,metric,id,target_date,created_at,snapshot) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, k.Tenant, k.Device, k.Metric, run.Summary.Id, run.Summary.Date, run.Summary.CreatedAt, string(raw))
	return err
}

// InsightSeries uses event time for alignment and receipt time for point-in-time replay.
// Missing buckets stay nil, including on days when a meter was completely offline.
func (s *PostgresStore) InsightSeries(ctx context.Context, k *pb.InsightKey, from, to, known time.Time, step time.Duration) ([]*float64, error) {
	out := make([]*float64, int(to.Sub(from)/step))
	ready, err := s.historyReady(ctx, k.Tenant, k.Device, from, to)
	if err != nil {
		return nil, err
	}
	if ready {
		points, err := s.history.Series(ctx, k.Tenant, k.Device, k.Metric, from, to, known, step)
		if err == nil {
			for _, p := range points {
				bucket := int(p.At.Sub(from) / step)
				if bucket >= 0 && bucket < len(out) {
					out[bucket] = &p.Value
				}
			}
			return out, nil
		}
	}
	rows, err := s.db.QueryContext(ctx, `SELECT (ts-$4::bigint)/$7::bigint,avg((payload->>$3)::double precision)
 FROM telemetry_records WHERE tenant_id=$1 AND device_id=$2 AND ts >= $4 AND ts < $5 AND received_at <= $6 AND ts < $8
 AND jsonb_typeof(payload->$3)='number' GROUP BY 1`, k.Tenant, k.Device, k.Metric, from.UnixMilli(), to.UnixMilli(), known, step.Milliseconds(), known.UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var bucket int
		var v float64
		if err := rows.Scan(&bucket, &v); err != nil {
			return nil, err
		}
		out[bucket] = &v
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if err = telemetrypg.CheckRawCoverage(ctx, s.db, k.Tenant, k.Device, from, to, false); err != nil {
		return nil, err
	}
	return out, nil
}

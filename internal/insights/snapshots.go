package insights

import (
	"context"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	insight "iot/internal/insights/domain"
	pb "iot/proto/core/v1"
)

func keyOf(k *pb.InsightKey) insight.Key {
	return insight.Key{Tenant: k.GetTenant(), Device: k.GetDevice(), Metric: k.GetMetric()}
}

func (s *Service) profile(ctx context.Context, k *pb.InsightKey) (*pb.InsightProfile, error) {
	data, err := s.repo.InsightProfile(ctx, keyOf(k))
	if err != nil || data == nil {
		return nil, err
	}
	p := new(pb.InsightProfile)
	return p, protojson.Unmarshal(data, p)
}

func (s *Service) saveProfile(ctx context.Context, k *pb.InsightKey, p *pb.InsightProfile) error {
	data, err := protojson.Marshal(p)
	if err != nil {
		return err
	}
	return s.repo.SaveInsightProfile(ctx, keyOf(k), insight.Profile{Revision: p.Revision, Settings: data})
}

func (s *Service) run(ctx context.Context, k *pb.InsightKey, id string) (*pb.InsightRun, error) {
	data, err := s.repo.InsightRun(ctx, keyOf(k), id)
	if err != nil {
		return nil, err
	}
	run := new(pb.InsightRun)
	return run, protojson.Unmarshal(data, run)
}

func (s *Service) saveRun(ctx context.Context, k *pb.InsightKey, r *pb.InsightRun, created time.Time) error {
	data, err := protojson.Marshal(r)
	if err != nil {
		return err
	}
	return s.repo.SaveInsightRun(ctx, keyOf(k), insight.Run{RunSummary: insight.RunSummary{ID: r.Summary.Id, Date: r.Summary.Date, CreatedAt: created}, Snapshot: data})
}

func summaries(runs []insight.RunSummary) []*pb.InsightRunSummary {
	var out []*pb.InsightRunSummary
	for _, r := range runs {
		out = append(out, &pb.InsightRunSummary{Id: r.ID, Date: r.Date, CreatedAt: r.CreatedAt.UTC().Format(time.RFC3339Nano)})
	}
	return out
}

func alarmEvents(events []insight.VehicleAlarm) []*pb.VehicleAlarmEvent {
	var out []*pb.VehicleAlarmEvent
	for _, e := range events {
		v := &pb.VehicleAlarmEvent{Metric: e.Metric, Direction: e.Direction, Threshold: e.Threshold, Opened: e.Opened.UTC().Format(time.RFC3339Nano)}
		if e.Recovered != nil {
			v.Recovered = e.Recovered.UTC().Format(time.RFC3339Nano)
		}
		if e.Closed != nil {
			v.Retired = e.Closed.UTC().Format(time.RFC3339Nano)
		}
		out = append(out, v)
	}
	return out
}

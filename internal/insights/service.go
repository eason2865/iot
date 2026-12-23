package insights

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"iot/internal/contracts"
	"iot/internal/device"
	insight "iot/internal/insights/domain"
	"iot/internal/productmodel"
	pb "iot/proto/core/v1"
)

type Repository interface {
	ReadVehicleSamples(context.Context, string, string, time.Time, time.Time, []string, func(insight.VehicleSample)) error
	VehicleAlarmWindow(context.Context, string, string, time.Time, time.Time) ([]*pb.VehicleAlarmEvent, bool, error)
	FleetDevice(context.Context, string, string) (device.Profile, error)
	ProductModel(context.Context, string, string, int) (productmodel.Model, error)
	InsightProfile(context.Context, *pb.InsightKey) (*pb.InsightProfile, error)
	SaveInsightProfile(context.Context, *pb.InsightKey, *pb.InsightProfile) error
	InsightRecent(context.Context, *pb.InsightKey) ([]*pb.InsightRunSummary, error)
	InsightRun(context.Context, *pb.InsightKey, string) (*pb.InsightRun, error)
	SaveInsightRun(context.Context, *pb.InsightKey, *pb.InsightRun) error
	InsightSeries(context.Context, *pb.InsightKey, time.Time, time.Time, time.Time, time.Duration) ([]*float64, error)
}
type Service struct {
	pb.UnimplementedInsightServiceServer
	repo      Repository
	providers Providers
}

func New(repo Repository, p Providers) *Service { return &Service{repo: repo, providers: p} }
func bad(msg string) error                      { return status.Error(codes.InvalidArgument, msg) }
func dbErr(err error) error {
	switch {
	case errors.Is(err, contracts.ErrNotFound):
		return status.Error(codes.NotFound, "设备、配置或预测记录不存在")
	case errors.Is(err, contracts.ErrConfigConflict):
		return status.Error(codes.Aborted, "配置已变更，请刷新")
	default:
		return status.Error(codes.Internal, "预测数据读取或写入失败")
	}
}
func (s *Service) metric(ctx context.Context, k *pb.InsightKey) (device.Profile, productmodel.Metric, error) {
	var field productmodel.Metric
	if contracts.ValidateDeviceIdentity(k.GetTenant(), k.GetDevice()) != nil || contracts.ValidateStorageField("metric", k.GetMetric(), 64) != nil {
		return device.Profile{}, field, bad("设备或测点无效")
	}
	d, err := s.repo.FleetDevice(ctx, k.Tenant, k.Device)
	if err != nil {
		return d, field, dbErr(err)
	}
	m, err := s.repo.ProductModel(ctx, k.Tenant, d.ProductID, d.ModelVersion)
	if err != nil {
		return d, field, dbErr(err)
	}
	field, ok := m.FindMetric(k.Metric)
	if !ok {
		return d, field, bad("绑定的物模型没有该测点")
	}
	return d, field, nil
}
func (s *Service) GetProfile(ctx context.Context, k *pb.InsightKey) (*pb.InsightWorkspace, error) {
	if _, _, err := s.metric(ctx, k); err != nil {
		return nil, err
	}
	p, err := s.repo.InsightProfile(ctx, k)
	if err != nil {
		return nil, dbErr(err)
	}
	if p == nil {
		p = &pb.InsightProfile{IntervalMinutes: 15, TimeZone: "UTC", Provider: "local"}
	}
	recent, err := s.repo.InsightRecent(ctx, k)
	if err != nil {
		return nil, dbErr(err)
	}
	return &pb.InsightWorkspace{Profile: p, Recent: recent, ExternalEnabled: s.providers.forecast.URL != "", ChatEnabled: s.providers.chat.URL != ""}, nil
}
func (s *Service) bindings(ctx context.Context, k *pb.InsightKey, p *pb.InsightProfile) (productmodel.Metric, error) {
	d, field, err := s.metric(ctx, k)
	if err != nil || p.Storage == nil {
		return field, err
	}
	st := p.Storage
	if field.Unit != "kW" || d.SiteID == "" || !validateStorage(st) || contracts.ValidateDeviceIdentity(k.Tenant, st.BatteryDevice) != nil || k.Device == st.BatteryDevice {
		return field, bad("储能计划需要独立的 kW 负荷测点、站点和有效电池参数")
	}
	battery, err := s.repo.FleetDevice(ctx, k.Tenant, st.BatteryDevice)
	if err != nil {
		return field, dbErr(err)
	}
	if battery.SiteID != d.SiteID {
		return field, bad("电池与负荷表必须属于同一站点")
	}
	if st.BatteryPowerMetric != "" {
		_, m, err := s.metric(ctx, &pb.InsightKey{Tenant: k.Tenant, Device: st.BatteryDevice, Metric: st.BatteryPowerMetric})
		if err != nil {
			return field, err
		}
		if m.Unit != "kW" {
			return field, bad("电池功率单位必须为 kW")
		}
	}
	return field, nil
}
func (s *Service) SaveProfile(ctx context.Context, in *pb.SaveInsightProfile) (*pb.InsightProfile, error) {
	p := in.Profile
	if p == nil || p.Revision < 0 || p.Revision == math.MaxInt32 || (p.IntervalMinutes != 15 && p.IntervalMinutes != 30 && p.IntervalMinutes != 60) || (p.Provider != "local" && p.Provider != "external") {
		return nil, bad("预测设置无效")
	}
	if _, err := siteLocation(p.TimeZone); err != nil {
		return nil, err
	}
	if p.Provider == "external" && s.providers.forecast.URL == "" {
		return nil, bad("管理员尚未配置时序模型 API")
	}
	if _, err := s.bindings(ctx, in.Key, p); err != nil {
		return nil, err
	}
	saved := proto.CloneOf(p)
	saved.Revision++
	if err := s.repo.SaveInsightProfile(ctx, in.Key, saved); err != nil {
		return nil, dbErr(err)
	}
	return saved, nil
}
func (s *Service) series(ctx context.Context, k *pb.InsightKey, p *pb.InsightProfile, from, to, known time.Time) ([]*float64, error) {
	step := time.Duration(p.IntervalMinutes) * time.Minute
	values, err := s.repo.InsightSeries(ctx, k, from, to, known, step)
	if err != nil {
		return nil, dbErr(err)
	}
	if st := p.Storage; st != nil && st.BatteryPowerMetric != "" {
		battery, err := s.repo.InsightSeries(ctx, &pb.InsightKey{Tenant: k.Tenant, Device: st.BatteryDevice, Metric: st.BatteryPowerMetric}, from, to, known, step)
		if err != nil {
			return nil, dbErr(err)
		}
		for i, v := range values {
			if v == nil || battery[i] == nil {
				values[i] = nil
				continue
			}
			b := *battery[i]
			if st.DischargeNegative {
				b = -b
			}
			*v += b
		}
	}
	return values, nil
}
func validScenario(st *pb.StorageSettings, sc *pb.Scenario) bool {
	if sc == nil || sc.ShutdownHour == nil && sc.ReservePct == nil {
		return true
	}
	return st != nil && (sc.ReservePct == nil || valid(*sc.ReservePct, 0, st.InitialPct) && *sc.ReservePct < st.MaxPct) && (sc.ShutdownHour == nil || *sc.ShutdownHour >= 0 && *sc.ShutdownHour < 24)
}
func sameRequest(run *pb.InsightRun, in *pb.InsightRunRequest) (*pb.InsightRun, error) {
	if run.Summary.Date != in.Date || run.Profile.Revision != in.Revision || !proto.Equal(run.Scenario, in.Scenario) {
		return nil, status.Error(codes.AlreadyExists, "请求标识已用于另一方案")
	}
	return run, nil
}
func (s *Service) CreateRun(ctx context.Context, in *pb.InsightRunRequest) (*pb.InsightRun, error) {
	if _, err := uuid.Parse(in.Id); err != nil {
		return nil, bad("需要有效的请求标识")
	}
	k := in.Key
	if contracts.ValidateDeviceIdentity(k.GetTenant(), k.GetDevice()) != nil || k.GetMetric() == "" {
		return nil, bad("设备或测点无效")
	}
	if in.Scenario == nil {
		in.Scenario = &pb.Scenario{}
	}
	existing, err := s.repo.InsightRun(ctx, k, in.Id)
	if err == nil {
		return sameRequest(existing, in)
	}
	if !errors.Is(err, contracts.ErrNotFound) {
		return nil, dbErr(err)
	}
	p, err := s.repo.InsightProfile(ctx, k)
	if err != nil {
		return nil, dbErr(err)
	}
	if p == nil || p.Revision != in.Revision {
		return nil, status.Error(codes.Aborted, "请先保存配置并刷新版本")
	}
	field, err := s.bindings(ctx, k, p)
	if err != nil {
		return nil, err
	}
	if !validScenario(p.Storage, in.Scenario) {
		return nil, bad("场景约束超出电池范围")
	}
	start, end, err := siteDay(in.Date, p.TimeZone)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	if in.Date > calendarDate(now.In(start.Location())).AddDate(0, 0, 1).Format(time.DateOnly) {
		return nil, bad("目标日期最晚为站点明天")
	}
	known := now
	if start.Before(known) {
		known = start
	}
	stepDuration := time.Duration(p.IntervalMinutes) * time.Minute
	from := dayStart(calendarDate(start).AddDate(0, 0, -historyDays), start.Location())
	if end.Sub(start)%stepDuration != 0 || start.Sub(from)%stepDuration != 0 {
		return nil, bad("时区变化与采样周期不匹配，请使用 15 分钟")
	}
	history, err := s.series(ctx, k, p, from, start, known)
	if err != nil {
		return nil, err
	}
	n := int(end.Sub(start) / stepDuration)
	values, baseline, err := predict(history, from, start, stepDuration, n)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	model := "local-daytype-v1"
	if p.Provider == "external" {
		if s.providers.forecast.URL == "" {
			return nil, status.Error(codes.FailedPrecondition, "外部预测服务未配置")
		}
		values, err = s.providers.predict(ctx, history, start, p.IntervalMinutes, field.Unit, n)
		if err != nil {
			return nil, status.Error(codes.Unavailable, "时序模型请求失败或返回数据无效")
		}
		model = s.providers.forecast.Name
	}
	run := &pb.InsightRun{Summary: &pb.InsightRunSummary{Id: in.Id, Date: in.Date, CreatedAt: now.UTC().Format(time.RFC3339Nano)}, Start: start.Format(time.RFC3339), Profile: p, Scenario: in.Scenario, Unit: field.Unit, Model: model, Forecast: values, BaselineForecast: baseline}
	for i, v := range values {
		if !valid(v, -1e15, 1e15) || p.Storage == nil && !field.Contains(v) {
			return nil, bad("预测超出测点范围")
		}
		if p.Storage != nil && in.Scenario.ShutdownHour != nil && slotHour(start, i, int(p.IntervalMinutes)) >= int(*in.Scenario.ShutdownHour) {
			values[i] = 0
		}
	}
	if p.Storage != nil {
		st := proto.CloneOf(p.Storage)
		if in.Scenario.ReservePct != nil {
			st.ReservePct = *in.Scenario.ReservePct
		}
		step := int(p.IntervalMinutes)
		run.PowerKw, run.SocPct = schedule(values, st, step, start)
		flat := make([]float64, n)
		for i := range flat {
			flat[i] = st.DischargeKw
		}
		run.FixedPowerKw, _ = schedule(flat, st, step, start)
		run.EstimatedGain = bill(values, run.FixedPowerKw, st, step, start) - bill(values, run.PowerKw, st, step, start)
	}
	if err = s.repo.SaveInsightRun(ctx, k, run); err != nil {
		return nil, dbErr(err)
	}
	stored, err := s.repo.InsightRun(ctx, k, in.Id)
	if err != nil {
		return nil, dbErr(err)
	}
	return sameRequest(stored, in)
}
func (s *Service) GetRun(ctx context.Context, in *pb.ReadInsightRun) (*pb.InsightRun, error) {
	if _, err := uuid.Parse(in.Id); err != nil || contracts.ValidateDeviceIdentity(in.Key.GetTenant(), in.Key.GetDevice()) != nil || in.Key.GetMetric() == "" {
		return nil, bad("记录标识无效")
	}
	run, err := s.repo.InsightRun(ctx, in.Key, in.Id)
	if err != nil {
		return nil, dbErr(err)
	}
	return run, nil
}
func (s *Service) ReviewRun(ctx context.Context, in *pb.ReadInsightRun) (*pb.InsightReview, error) {
	run, err := s.GetRun(ctx, in)
	if err != nil {
		return nil, err
	}
	start, err := time.Parse(time.RFC3339, run.Start)
	if err != nil {
		return nil, dbErr(err)
	}
	loc, err := siteLocation(run.Profile.TimeZone)
	if err != nil {
		return nil, err
	}
	start = start.In(loc)
	end := start.Add(time.Duration(len(run.Forecast)) * time.Duration(run.Profile.IntervalMinutes) * time.Minute)
	if time.Now().Before(end) {
		return nil, status.Error(codes.FailedPrecondition, "目标日尚未结束")
	}
	series, err := s.series(ctx, in.Key, run.Profile, start, end, time.Now())
	if err != nil {
		return nil, err
	}
	out := new(pb.InsightReview)
	for i, v := range series {
		if v == nil {
			return nil, status.Error(codes.FailedPrecondition, "目标日实测数据不完整")
		}
		out.Actual = append(out.Actual, *v)
		out.Mae += math.Abs(*v-run.Forecast[i]) / float64(len(series))
		out.BaselineMae += math.Abs(*v-run.BaselineForecast[i]) / float64(len(series))
	}
	if st := run.Profile.Storage; st != nil {
		out.PlanCost = bill(out.Actual, run.PowerKw, st, int(run.Profile.IntervalMinutes), start)
		out.FixedCost = bill(out.Actual, run.FixedPowerKw, st, int(run.Profile.IntervalMinutes), start)
	}
	return out, nil
}
func (s *Service) SuggestScenario(ctx context.Context, in *pb.ScenarioQuestion) (*pb.ScenarioSuggestion, error) {
	if s.providers.chat.URL == "" {
		return nil, status.Error(codes.FailedPrecondition, "对话模型未配置")
	}
	if strings.TrimSpace(in.Question) == "" || len([]rune(in.Question)) > 500 {
		return nil, bad("请输入 1 至 500 字的问题")
	}
	run, err := s.GetRun(ctx, &pb.ReadInsightRun{Key: in.Key, Id: in.Id})
	if err != nil {
		return nil, err
	}

	suggestion, err := s.providers.suggest(ctx, run, in.Question, in.Language)
	if err != nil || !validScenario(run.Profile.Storage, suggestion.GetScenario()) {
		return nil, status.Error(codes.Unavailable, "模型返回的建议无效")
	}
	return suggestion, nil
}

package insights

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"iot/internal/contracts"
	insight "iot/internal/insights/domain"
	pb "iot/proto/core/v1"
)

const vehicleContinuity = 15 * time.Minute

type reading struct {
	at    time.Time
	value float64
}

func (r reading) connected(at time.Time) bool {
	return !r.at.IsZero() && at.After(r.at) && at.Sub(r.at) <= vehicleContinuity
}

type vehicleDay struct {
	result   *pb.VehicleReportResult
	odo, soc reading
}

func (day *vehicleDay) observe(s insight.VehicleSample) {
	r := day.result
	for key, v := range map[string]*float64{"speedKmh": s.Speed, "odometerKm": s.Odometer, "tractionBatterySocPct": s.SOC, "fuelLevelPct": s.Fuel} {
		if v == nil {
			continue
		}
		stamp := s.At.Format(time.RFC3339Nano)
		m := r.Metrics[key]
		if m == nil {
			m = &pb.VehicleMetricSummary{Minimum: *v, Maximum: *v, FirstAt: stamp}
			r.Metrics[key] = m
		}
		m.Minimum = math.Min(m.Minimum, *v)
		m.Maximum = math.Max(m.Maximum, *v)
		m.Last = *v
		m.LastAt = stamp
		m.Samples++
	}
	if v := s.Odometer; v != nil {
		if !day.odo.at.IsZero() {
			if *v < day.odo.value {
				r.OdometerResets++
			}
			if !day.odo.connected(s.At) {
				r.OdometerGaps++
			} else if *v >= day.odo.value {
				if r.ObservedKm == nil {
					r.ObservedKm = new(float64)
				}
				*r.ObservedKm += *v - day.odo.value
			}
		}
		day.odo = reading{s.At, *v}
	}
	if v := s.SOC; v != nil {
		continuous := day.soc.connected(s.At)
		if !continuous && !day.soc.at.IsZero() {
			r.SocGaps++
		}
		if *v < r.ReservePct && (!continuous || day.soc.value >= r.ReservePct) {
			r.LowSocEpisodes++
		}
		if continuous {
			minutes := s.At.Sub(day.soc.at).Minutes()
			r.SocCoveredMinutes += minutes
			if *v < r.ReservePct && day.soc.value < r.ReservePct {
				r.LowSocMinutes += minutes
			}
		}
		day.soc = reading{s.At, *v}
	}
}

type consumptionHistory struct {
	lastSOC, lastOdo           reading
	pairAt                     time.Time
	pairSOC, pairOdo, km, drop float64
}

func (h *consumptionHistory) observe(s insight.VehicleSample) {
	if s.SOC != nil {
		if !h.lastSOC.at.IsZero() && *s.SOC > h.lastSOC.value {
			h.pairAt = time.Time{}
		}
		h.lastSOC = reading{s.At, *s.SOC}
	}
	if s.Odometer != nil {
		if !h.lastOdo.at.IsZero() && *s.Odometer < h.lastOdo.value {
			h.pairAt = time.Time{}
		}
		h.lastOdo = reading{s.At, *s.Odometer}
	}
	if s.Odometer == nil || s.SOC == nil {
		return
	}
	distance := *s.Odometer - h.pairOdo
	drop := h.pairSOC - *s.SOC
	if !h.pairAt.IsZero() && s.At.Sub(h.pairAt) <= vehicleContinuity && distance > 0 && drop >= 0 {
		h.km += distance
		h.drop += drop
	}
	h.pairAt = s.At
	h.pairOdo = *s.Odometer
	h.pairSOC = *s.SOC
}
func (h consumptionHistory) estimate(km, reserve float64, now time.Time, lang reportLanguage) *pb.VehicleChargeEstimate {
	e := &pb.VehicleChargeEstimate{PlannedKm: km, HistoryKm: h.km}
	if !h.lastSOC.at.IsZero() {
		e.StartingSoc = &h.lastSOC.value
		e.StartingAt = h.lastSOC.at.Format(time.RFC3339Nano)
	}
	switch {
	case e.StartingSoc == nil || now.Sub(h.lastSOC.at) > vehicleContinuity:
		e.Reason = lang.text("缺少最近 15 分钟的电量读数", "No charge reading in the last 15 minutes")
	case h.km < 10 || h.drop < 1:
		e.Reason = lang.text("近 7 天有效行驶里程不足 10 km 或累计耗电不足 1 个百分点", "Less than 10 km or one percentage point of charge use over the last 7 days")
	default:
		finish := math.Max(0, h.lastSOC.value-km*h.drop/h.km)
		e.FinishPct = &finish
		e.BelowReserve = finish < reserve
	}
	return e
}

func (s *Service) VehicleReport(ctx context.Context, in *pb.VehicleReportRequest) (*pb.VehicleReportResult, error) {
	if contracts.ValidateDeviceIdentity(in.Tenant, in.Device) != nil {
		return nil, bad("车辆或时区无效")
	}
	reserve := 20.
	if in.ReservePct != nil {
		reserve = *in.ReservePct
	}
	if !insight.InRange(reserve, 0, 100) || in.PlannedKm != nil && !insight.InRange(*in.PlannedKm, 0, 100000) {
		return nil, bad("备用电量或计划里程无效")
	}
	now := time.Now().UTC()
	from, to, err := insight.SiteDay(in.Date, in.TimeZone)
	if err != nil {
		return nil, bad(err.Error())
	}
	if from.After(now) {
		return nil, bad("请选择今天或过去的日期")
	}

	if to.After(now) {
		to = now
	}
	d, err := s.repo.FleetDevice(ctx, in.Tenant, in.Device)
	if err != nil {
		return nil, dbErr(err)
	}
	model, err := s.repo.ProductModel(ctx, in.Tenant, d.ProductID, d.ModelVersion)
	if err != nil {
		return nil, dbErr(err)
	}
	speed, ok := model.FindMetric("speedKmh")
	odo, hasOdo := model.FindMetric("odometerKm")
	if !ok || speed.Unit != "km/h" || !hasOdo || odo.Unit != "km" {
		return nil, bad("车辆物模型需要车速 km/h 和里程 km 测点")
	}
	soc, _ := model.FindMetric("tractionBatterySocPct")
	fuel, _ := model.FindMetric("fuelLevelPct")
	fields := []string{speed.Key, odo.Key}
	if soc.Unit == "%" {
		fields = append(fields, soc.Key)
	}
	if fuel.Unit == "%" {
		fields = append(fields, fuel.Key)
	}
	clean := func(sample insight.VehicleSample) insight.VehicleSample {
		if sample.Speed != nil && !speed.Contains(*sample.Speed) {
			sample.Speed = nil
		}
		if sample.Odometer != nil && (!odo.Contains(*sample.Odometer) || *sample.Odometer < 0) {
			sample.Odometer = nil
		}
		if sample.SOC != nil && (!soc.Contains(*sample.SOC) || !insight.InRange(*sample.SOC, 0, 100)) {
			sample.SOC = nil
		}
		if sample.Fuel != nil && (!fuel.Contains(*sample.Fuel) || !insight.InRange(*sample.Fuel, 0, 100)) {
			sample.Fuel = nil
		}
		return sample
	}
	r := &pb.VehicleReportResult{Date: in.Date, ReservePct: reserve, Metrics: make(map[string]*pb.VehicleMetricSummary), ChatEnabled: s.providers.chat.URL != ""}
	day := vehicleDay{result: r}
	if err = s.repo.ReadVehicleSamples(ctx, in.Tenant, in.Device, from, to, fields, func(sample insight.VehicleSample) { day.observe(clean(sample)) }); err != nil {
		return nil, dbErr(err)
	}
	alarms, more, err := s.repo.VehicleAlarmWindow(ctx, in.Tenant, in.Device, from, to)
	r.Alarms, r.MoreAlarms = alarmEvents(alarms), more
	if err != nil {
		return nil, dbErr(err)
	}
	if in.PlannedKm != nil {
		var h consumptionHistory
		if soc.Unit == "%" {
			tripFields := []string{odo.Key, soc.Key}
			if err = s.repo.ReadVehicleSamples(ctx, in.Tenant, in.Device, now.AddDate(0, 0, -7), now, tripFields, func(sample insight.VehicleSample) { h.observe(clean(sample)) }); err != nil {
				return nil, dbErr(err)
			}
		}
		r.Estimate = h.estimate(*in.PlannedKm, reserve, now, reportLanguage(in.Language))
	}
	return r, nil
}

func (s *Service) VehicleQuestion(ctx context.Context, in *pb.VehicleReportRequest) (*pb.VehicleAnswer, error) {
	if s.providers.chat.URL == "" {
		return nil, status.Error(codes.FailedPrecondition, "未配置共享语言模型")
	}
	if strings.TrimSpace(in.Question) == "" || len([]rune(in.Question)) > 500 {
		return nil, bad("请输入 1 至 500 字的问题")
	}
	evidence, err := s.VehicleReport(ctx, in)
	if err != nil {
		return nil, err
	}
	raw, err := (protojson.MarshalOptions{EmitDefaultValues: true}).Marshal(evidence)
	if err != nil {
		return nil, dbErr(err)
	}
	data, err := json.Marshal(map[string]any{"question": in.Question, "evidence": json.RawMessage(raw), "timeZone": in.TimeZone})
	if err != nil {
		return nil, dbErr(err)
	}
	selection, err := s.providers.chatText(ctx, vehicleQuestionPrompt, string(data), true)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "语言模型未能返回车辆分析")
	}
	return &pb.VehicleAnswer{Evidence: evidence, Answer: renderVehicleAnswer(evidence, in.TimeZone, selection, in.Language)}, nil
}

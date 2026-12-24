package domain

import (
	"errors"
	"time"
)

type ForecastWindow struct {
	From, Start, End, Known time.Time
	step                    time.Duration
}

func Window(date, zone string, minutes int32, now time.Time) (ForecastWindow, error) {
	start, end, err := SiteDay(date, zone)
	if err != nil {
		return ForecastWindow{}, err
	}
	if date > calendarDate(now.In(start.Location())).AddDate(0, 0, 1).Format(time.DateOnly) {
		return ForecastWindow{}, errors.New("目标日期最晚为站点明天")
	}
	known := now
	if start.Before(known) {
		known = start
	}
	step := time.Duration(minutes) * time.Minute
	from := dayStart(calendarDate(start).AddDate(0, 0, -historyDays), start.Location())
	if step <= 0 || end.Sub(start)%step != 0 || start.Sub(from)%step != 0 {
		return ForecastWindow{}, errors.New("时区变化与采样周期不匹配，请使用 15 分钟")
	}
	return ForecastWindow{from, start, end, known, step}, nil
}

var errCoverage = errors.New("历史覆盖不足，请检查所选测点和采样周期")

const historyDays = 14

// The comparison forecast uses last week's slot when available. The local model
// estimates the conditional mean for the target weekday/weekend class.
func (w ForecastWindow) Predict(history []*float64) (local, baseline []float64, err error) {
	from, start, step := w.From, w.Start, w.step
	if step <= 0 || !w.End.After(start) {
		return nil, nil, errors.New("预测时间窗口无效")
	}
	n := int(w.End.Sub(start) / step)
	local = make([]float64, n)
	baseline = make([]float64, n)
	weekend := func(day time.Time) bool { return day.Weekday() == time.Saturday || day.Weekday() == time.Sunday }
	// Match local clock minutes, not elapsed offsets. Average both
	// occurrences of a repeated slot so each historical date has one vote.
	type observation struct {
		mean  float64
		count int
	}
	samples := map[[2]int]observation{}
	for i, v := range history {
		if v == nil {
			continue
		}
		t := from.Add(time.Duration(i) * step)
		key := [2]int{t.Year()*1000 + t.YearDay(), t.Hour()*60 + t.Minute()}
		obs := samples[key]
		obs.count++
		obs.mean += (*v - obs.mean) / float64(obs.count)
		samples[key] = obs
	}
	targetDate := calendarDate(start)
	for slot := 0; slot < n; slot++ {
		at := start.Add(time.Duration(slot) * step)
		var all, similar []float64
		for day := 0; day < historyDays; day++ {
			date := targetDate.AddDate(0, 0, day-historyDays)
			obs := samples[[2]int{date.Year()*1000 + date.YearDay(), at.Hour()*60 + at.Minute()}]
			if obs.count == 0 {
				continue
			}
			all = append(all, obs.mean)
			if weekend(date) == weekend(start) {
				similar = append(similar, obs.mean)
			}
		}
		if len(all) < 2 {
			return nil, nil, errCoverage
		}
		if len(similar) == 0 {
			similar = all
		}
		for i, v := range similar {
			local[slot] += (v - local[slot]) / float64(i+1)
		}
		baseline[slot] = all[len(all)-1]
		priorDate := targetDate.AddDate(0, 0, -7)
		if prior := samples[[2]int{priorDate.Year()*1000 + priorDate.YearDay(), at.Hour()*60 + at.Minute()}]; prior.count != 0 {
			baseline[slot] = prior.mean
		}
	}
	return
}

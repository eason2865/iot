// Package insights forecasts configured numeric measurements and evaluates storage schedules.
package insights

import (
	"errors"
	"math"
	"sort"
	"time"

	pb "iot/proto/core/v1"
)

var errCoverage = errors.New("历史覆盖不足，请检查所选测点和采样周期")

const historyDays = 14

// The comparison forecast uses last week's slot when available. The local model
// estimates the conditional mean for the target weekday/weekend class.
func predict(history []*float64, start time.Time, n int) (local, baseline []float64, err error) {
	local = make([]float64, n)
	baseline = make([]float64, n)
	weekend := func(day time.Time) bool { return day.Weekday() == time.Saturday || day.Weekday() == time.Sunday }
	for slot := 0; slot < n; slot++ {
		var all, similar []float64
		for day := 0; day < historyDays; day++ {
			v := history[day*n+slot]
			if v == nil {
				continue
			}
			all = append(all, *v)
			if weekend(start.AddDate(0, 0, day-historyDays)) == weekend(start) {
				similar = append(similar, *v)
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
		if prior := history[(historyDays-7)*n+slot]; prior != nil {
			baseline[slot] = *prior
		}
	}
	return
}
func valid(v, lo, hi float64) bool { return v >= lo && v <= hi }
func validateStorage(s *pb.StorageSettings) bool {
	if !valid(s.CapacityKwh, 0.001, 1e9) || !valid(s.ReservePct, 0, 100) || !valid(s.InitialPct, s.ReservePct, 100) || !valid(s.MaxPct, s.InitialPct, 100) || s.MaxPct <= s.ReservePct || !valid(s.ChargeKw, 0.001, 1e9) || !valid(s.DischargeKw, 0.001, 1e9) || !valid(s.ChargeEfficiency, 0.01, 1) || !valid(s.DischargeEfficiency, 0.01, 1) || len(s.HourlyPrices) != 24 {
		return false
	}
	for _, p := range s.HourlyPrices {
		if !valid(p, 0, 100) {
			return false
		}
	}
	return true
}

// Shortest path on a discretized battery-energy grid, including the exact initial
// state. Both schedules must end at that same state. Power is AC-side discharge.
func schedule(load []float64, s *pb.StorageSettings, minutes int) (power, soc []float64) {
	levels := []float64{s.InitialPct * s.CapacityKwh / 100}
	for i := 0; i <= 100; i++ {
		v := (s.ReservePct + (s.MaxPct-s.ReservePct)*float64(i)/100) * s.CapacityKwh / 100
		if math.Abs(v-levels[0]) > 1e-10 {
			levels = append(levels, v)
		}
	}
	sort.Float64s(levels)
	start := sort.SearchFloat64s(levels, s.InitialPct*s.CapacityKwh/100)
	hours := float64(minutes) / 60
	ac := func(before, after float64) float64 {
		p := (before - after) / hours
		if p >= 0 {
			return p * s.DischargeEfficiency
		}
		return p / s.ChargeEfficiency
	}
	costs := make([]float64, len(levels))
	for j := range costs {
		costs[j] = math.Inf(1)
	}
	costs[start] = 0
	parents := make([][]int, len(load))
	for t, demand := range load {
		price := s.HourlyPrices[t*minutes/60]
		next := make([]float64, len(levels))
		parents[t] = make([]int, len(levels))
		for j, after := range levels {
			next[j] = math.Inf(1)
			for i, before := range levels {
				p := ac(before, after)
				if p > math.Min(s.DischargeKw, math.Max(demand, 0))+1e-9 || -p > s.ChargeKw+1e-9 {
					continue
				}
				// Optimize incremental purchase cost. A tiny throughput penalty breaks equal-price ties.
				cost := costs[i] + (math.Max(0, demand-p)-math.Max(0, demand))*hours*price + math.Abs(p)*hours*1e-10
				if cost < next[j] {
					next[j] = cost
					parents[t][j] = i
				}
			}
		}
		costs = next
	}
	power = make([]float64, len(load))
	soc = make([]float64, len(load))
	j := start
	for t := len(load) - 1; t >= 0; t-- {
		i := parents[t][j]
		power[t] = ac(levels[i], levels[j])
		soc[t] = 100 * levels[j] / s.CapacityKwh
		j = i
	}
	return
}
func bill(load, power []float64, s *pb.StorageSettings, minutes int) float64 {
	total := 0.
	for i, v := range load {
		total += math.Max(0, v-power[i]) * float64(minutes) / 60 * s.HourlyPrices[i*minutes/60]
	}
	return total
}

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

// Each segment describes the marginal cost of carrying additional battery-side
// kWh into the next slot. Its slot identifies the action to change when that
// energy is selected. Buying and avoiding a discharge have different prices.
type energySegment struct {
	slot          int
	kwh, price    float64
	undoDischarge bool
}

// Allocate a prefix of the sorted marginal costs to the originating slots.
func takeCheapest(segments []energySegment, amount float64, actions []float64) []energySegment {
	for len(segments) > 0 && amount > 0 {
		take := min(amount, segments[0].kwh)
		actions[segments[0].slot] += take
		segments[0].kwh -= take
		amount -= take
		if segments[0].kwh == 0 {
			segments = segments[1:]
		}
	}
	return segments
}

func schedule(load []float64, s *pb.StorageSettings, minutes int) (power, soc []float64) {
	hours := float64(minutes) / 60
	initial := s.InitialPct * s.CapacityKwh / 100
	reserve := s.ReservePct * s.CapacityKwh / 100
	maximum := s.MaxPct * s.CapacityKwh / 100
	low, high := initial, initial
	actions := make([]float64, len(load))
	var segments []energySegment

	for t, demand := range load {
		price := s.HourlyPrices[t*minutes/60]
		discharge := min(max(demand, 0), s.DischargeKw) * hours / s.DischargeEfficiency
		discharge = min(discharge, high-reserve)
		charge := min(s.ChargeKw*hours*s.ChargeEfficiency, maximum-low)
		surplus := min(charge, max(-demand, 0)*hours*s.ChargeEfficiency)

		// Start at the lowest reachable state (maximum discharge). Increasing
		// that state can use earlier energy, undo discharge, or charge now.
		actions[t] = -discharge
		for _, segment := range []energySegment{
			{t, discharge, price * s.DischargeEfficiency, true},
			{t, surplus, 0, false},
			{t, charge - surplus, price / s.ChargeEfficiency, false},
		} {
			if segment.kwh > 0 {
				segments = append(segments, segment)
			}
		}
		sort.SliceStable(segments, func(i, j int) bool {
			if segments[i].price == segments[j].price {
				return segments[i].undoDischarge && !segments[j].undoDischarge
			}
			return segments[i].price < segments[j].price
		})

		low -= discharge
		high += charge
		// The reserve forces the cheapest prefix into the plan. Capacity
		// makes the most expensive suffix unreachable from this slot on.
		if low < reserve {
			segments = takeCheapest(segments, reserve-low, actions)
			low = reserve
		}
		excess := high - maximum
		for excess > 0 && len(segments) > 0 {
			last := len(segments) - 1
			cut := min(excess, segments[last].kwh)
			segments[last].kwh -= cut
			excess -= cut
			if segments[last].kwh == 0 {
				segments = segments[:last]
			}
		}
		high = min(high, maximum)
	}
	takeCheapest(segments, initial-low, actions)

	power, soc = make([]float64, len(load)), make([]float64, len(load))
	energy := initial
	for t, delta := range actions {
		energy += delta
		soc[t] = 100 * energy / s.CapacityKwh
		if delta >= 0 {
			power[t] = -delta / (hours * s.ChargeEfficiency)
		} else {
			power[t] = -delta * s.DischargeEfficiency / hours
		}
	}
	return power, soc
}
func bill(load, power []float64, s *pb.StorageSettings, minutes int) float64 {
	total := 0.
	for i, v := range load {
		total += math.Max(0, v-power[i]) * float64(minutes) / 60 * s.HourlyPrices[i*minutes/60]
	}
	return total
}

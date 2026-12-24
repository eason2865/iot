package domain

import (
	"math"
	"slices"
	"sort"
	"time"

	"golang.org/x/text/currency"
)

type Tariff struct {
	Currency     string
	HourlyPrices []float64
}

type StorageSettings struct {
	Tariff
	CapacityKWh, InitialPct, ReservePct, MaxPct                  float64
	ChargeKW, DischargeKW, ChargeEfficiency, DischargeEfficiency float64
}

type Schedule struct {
	Forecast, PowerKW, SOCPct, FixedPowerKW []float64
	EstimatedGain                           float64
}

type EnergyCost struct{ Plan, Fixed float64 }

func (t Tariff) Evaluate(load, power, fixed []float64, minutes int, start time.Time) EnergyCost {
	return EnergyCost{Plan: t.bill(load, power, minutes, start), Fixed: t.bill(load, fixed, minutes, start)}
}

func (s StorageSettings) Allows(reserve *float64, shutdown *int32) bool {
	return (reserve == nil || InRange(*reserve, 0, s.InitialPct) && *reserve < s.MaxPct) &&
		(shutdown == nil || *shutdown >= 0 && *shutdown < 24)
}

// Plan uses the validated scenario and the site's civil clock. A shutdown
// changes only the planned demand, never the input forecast or profile.
func (s StorageSettings) Plan(load []float64, minutes int, start time.Time, reserve *float64, shutdown *int32) Schedule {
	if reserve != nil {
		s.ReservePct = *reserve
	}
	if shutdown != nil {
		load = slices.Clone(load)
		for i := range load {
			if slotHour(start, i, minutes) >= int(*shutdown) {
				load[i] = 0
			}
		}
	}
	power, soc := schedule(load, &s, minutes, start)
	flat := make([]float64, len(load))
	for i := range flat {
		flat[i] = s.DischargeKW
	}
	fixed, _ := schedule(flat, &s, minutes, start)
	cost := s.Evaluate(load, power, fixed, minutes, start)
	return Schedule{Forecast: load, PowerKW: power, SOCPct: soc, FixedPowerKW: fixed, EstimatedGain: cost.Fixed - cost.Plan}
}

func InRange(v, lo, hi float64) bool { return v >= lo && v <= hi }
func (s StorageSettings) Valid() bool {
	if _, err := currency.ParseISO(s.Currency); err != nil {
		return false
	}
	if !InRange(s.CapacityKWh, 0.001, 1e9) ||
		!InRange(s.ReservePct, 0, 100) ||
		!InRange(s.InitialPct, s.ReservePct, 100) ||
		!InRange(s.MaxPct, s.InitialPct, 100) || s.MaxPct <= s.ReservePct ||
		!InRange(s.ChargeKW, 0.001, 1e9) ||
		!InRange(s.DischargeKW, 0.001, 1e9) ||
		!InRange(s.ChargeEfficiency, 0.01, 1) ||
		!InRange(s.DischargeEfficiency, 0.01, 1) || len(s.HourlyPrices) != 24 {
		return false
	}
	for _, p := range s.HourlyPrices {
		if !InRange(p, 0, 100) {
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

func schedule(load []float64, s *StorageSettings, minutes int, start time.Time) (power, soc []float64) {
	hours := float64(minutes) / 60
	initial := s.InitialPct * s.CapacityKWh / 100
	reserve := s.ReservePct * s.CapacityKWh / 100
	maximum := s.MaxPct * s.CapacityKWh / 100
	low, high := initial, initial
	actions := make([]float64, len(load))
	var segments []energySegment

	for t, demand := range load {
		price := s.HourlyPrices[slotHour(start, t, minutes)]
		discharge := min(max(demand, 0), s.DischargeKW) * hours / s.DischargeEfficiency
		discharge = min(discharge, high-reserve)
		charge := min(s.ChargeKW*hours*s.ChargeEfficiency, maximum-low)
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
		soc[t] = 100 * energy / s.CapacityKWh
		if delta >= 0 {
			power[t] = -delta / (hours * s.ChargeEfficiency)
		} else {
			power[t] = -delta * s.DischargeEfficiency / hours
		}
	}
	return power, soc
}
func (s Tariff) bill(load, power []float64, minutes int, start time.Time) float64 {
	total := 0.
	for i, v := range load {
		total += math.Max(0, v-power[i]) * float64(minutes) / 60 * s.HourlyPrices[slotHour(start, i, minutes)]
	}
	return total
}

func slotHour(start time.Time, i, minutes int) int {
	return start.Add(time.Duration(i*minutes) * time.Minute).Hour()
}

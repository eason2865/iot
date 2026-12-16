package insights

import (
	"math"
	"math/rand"
	"testing"
	"time"

	pb "iot/proto/core/v1"
)

func TestStorageScheduleConservesEnergyAndKeepsReserve(t *testing.T) {
	settings := &pb.StorageSettings{CapacityKwh: 100, InitialPct: 35.123, ReservePct: 20, MaxPct: 90, ChargeKw: 40, DischargeKw: 30, ChargeEfficiency: .92, DischargeEfficiency: .93, HourlyPrices: make([]float64, 24)}
	load := make([]float64, 96)
	for i := range load {
		load[i] = 16
		if i < 28 {
			settings.HourlyPrices[i/4] = .3
		} else {
			settings.HourlyPrices[i/4] = 1.1
		}
		if i >= 68 {
			load[i] = 0
		}
	}
	power, soc := schedule(load, settings, 15, time.Time{})
	energy := settings.InitialPct
	for i, p := range power {
		if p > load[i]+1e-8 || p > settings.DischargeKw+1e-8 || -p > settings.ChargeKw+1e-8 {
			t.Fatal("power bound", i, p)
		}
		if p < 0 {
			energy -= p * .25 * settings.ChargeEfficiency
		} else {
			energy -= p * .25 / settings.DischargeEfficiency
		}
		if math.Abs(energy-soc[i]) > 1e-8 || soc[i] < settings.ReservePct-1e-8 || soc[i] > settings.MaxPct+1e-8 {
			t.Fatal("state of charge", i, soc[i], energy)
		}
	}
	if math.Abs(energy-settings.InitialPct) > 1e-8 || bill(load, power, settings, 15, time.Time{}) >= bill(load, make([]float64, 96), settings, 15, time.Time{}) {
		t.Fatal("no savings or unequal final balance")
	}
}

func TestLowPowerStorageUsesTariffWindow(t *testing.T) {
	settings := &pb.StorageSettings{CapacityKwh: 200, InitialPct: 50, MaxPct: 100, ChargeKw: 5, DischargeKw: 5, ChargeEfficiency: 1, DischargeEfficiency: 1, HourlyPrices: make([]float64, 24)}
	load := make([]float64, 96)
	for i := 48; i < len(load); i++ {
		load[i] = 5
		settings.HourlyPrices[i/4] = 1
	}
	power, soc := schedule(load, settings, 15, time.Time{})
	if cost := bill(load, power, settings, 15, time.Time{}); math.Abs(cost) > 1e-8 || math.Abs(soc[95]-50) > 1e-8 {
		t.Fatalf("purchase cost=%v, terminal SOC=%v", cost, soc[95])
	}
	for i, value := range power {
		want := -5.0
		if i >= 48 {
			want = 5
		}
		if math.Abs(value-want) > 1e-8 {
			t.Fatalf("slot %d power %v, want %v", i, value, want)
		}
	}
}

// With these integer limits and efficiencies, every reachability and tariff
// breakpoint is a multiple of 0.5 kWh. Enumerate feasible paths independently.
func TestStorageCostAgainstSmallBatteryOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(349))
	for scenario := 0; scenario < 60; scenario++ {
		s := &pb.StorageSettings{CapacityKwh: 4, ReservePct: 25, InitialPct: 50, MaxPct: 100, ChargeKw: 2, DischargeKw: 2, ChargeEfficiency: 1, DischargeEfficiency: 1, HourlyPrices: make([]float64, 24)}
		if scenario%2 == 0 {
			s.ChargeEfficiency = .5
		}
		if scenario%3 == 0 {
			s.DischargeEfficiency = .5
		}
		load := make([]float64, 4)
		for i := range load {
			load[i] = float64(rng.Intn(6) - 2)
			s.HourlyPrices[i] = float64(rng.Intn(4))
		}
		var cheapest func(int, float64) float64
		cheapest = func(t int, energy float64) float64 {
			if t == len(load) {
				if energy == 2 {
					return 0
				}
				return math.Inf(1)
			}
			best := math.Inf(1)
			for next := 1.0; next <= 4; next += .5 {
				ac := (energy - next) * s.DischargeEfficiency
				if next > energy {
					ac = (energy - next) / s.ChargeEfficiency
				}
				if ac > min(max(0, load[t]), s.DischargeKw) || -ac > s.ChargeKw {
					continue
				}
				cost := max(0, load[t]-ac)*s.HourlyPrices[t] + cheapest(t+1, next)
				best = min(best, cost)
			}
			return best
		}
		power, soc := schedule(load, s, 60, time.Time{})
		energy := 2.0
		for i, p := range power {
			if p > min(max(0, load[i]), s.DischargeKw)+1e-8 || -p > s.ChargeKw+1e-8 {
				t.Fatalf("case %d slot %d: power %v", scenario, i, p)
			}
			if p < 0 {
				energy -= p * s.ChargeEfficiency
			} else {
				energy -= p / s.DischargeEfficiency
			}
			if energy < 1-1e-8 || energy > 4+1e-8 || math.Abs(25*energy-soc[i]) > 1e-8 {
				t.Fatalf("case %d slot %d: SOC %v", scenario, i, soc[i])
			}
		}
		if got, want := bill(load, power, s, 60, time.Time{}), cheapest(0, 2); math.Abs(energy-2) > 1e-8 || math.Abs(got-want) > 1e-8 {
			t.Fatalf("case %d: cost %v, want %v; terminal energy %v", scenario, got, want, energy)
		}
	}
}

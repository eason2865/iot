package insights

import (
	pb "iot/proto/core/v1"
	"math"
	"testing"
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
	power, soc := schedule(load, settings, 15)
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
	if math.Abs(energy-settings.InitialPct) > 1e-8 || bill(load, power, settings, 15) >= bill(load, make([]float64, 96), settings, 15) {
		t.Fatal("no savings or unequal final balance")
	}
}

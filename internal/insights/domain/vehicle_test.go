package domain

import (
	"testing"
	"time"
)

func TestVehicleSeriesMergesPartialReadings(t *testing.T) {
	var got []VehicleSample
	series := NewVehicleSeries(func(s VehicleSample) { got = append(got, s) })
	at := time.UnixMilli(1)
	speed, odometer, soc, fuel, zero := 45., 901., 80., 62., 0.
	series.Add(VehicleSample{At: at, Speed: &speed, SOC: &soc})
	series.Add(VehicleSample{At: at, Odometer: &odometer, Fuel: &fuel, Speed: &zero})
	series.Add(VehicleSample{At: at.Add(time.Millisecond), Speed: &speed})
	series.Flush()
	series.Flush()
	if len(got) != 2 || got[0].Speed != &zero || got[0].Odometer != &odometer || got[0].SOC != &soc || got[0].Fuel != &fuel || got[1].SOC != nil {
		t.Fatal(got)
	}
}

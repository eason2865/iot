package domain

import "time"

// VehicleSample combines partial messages with the same event timestamp. A later
// received value of the same metric wins; absent fields never erase a reading.
type VehicleSample struct {
	At                         time.Time
	Speed, Odometer, SOC, Fuel *float64
}

// VehicleSeries merges ordered partial samples in one pass. Both readers
// order by event time, then receipt time and ID. Only flush on a clean EOF.
type VehicleSeries struct {
	current VehicleSample
	emit    func(VehicleSample)
}

func NewVehicleSeries(emit func(VehicleSample)) *VehicleSeries { return &VehicleSeries{emit: emit} }
func (s *VehicleSeries) Add(v VehicleSample) {
	if !s.current.At.Equal(v.At) {
		s.Flush()
		s.current.At = v.At.UTC()
	}
	if v.Speed != nil {
		s.current.Speed = v.Speed
	}
	if v.Odometer != nil {
		s.current.Odometer = v.Odometer
	}
	if v.SOC != nil {
		s.current.SOC = v.SOC
	}
	if v.Fuel != nil {
		s.current.Fuel = v.Fuel
	}
}
func (s *VehicleSeries) Flush() {
	if !s.current.At.IsZero() {
		s.emit(s.current)
		s.current = VehicleSample{}
	}
}

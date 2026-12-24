// Package insights forecasts configured numeric measurements and evaluates storage schedules.
package insights

import (
	"slices"

	insight "iot/internal/insights/domain"
	pb "iot/proto/core/v1"
)

func storageSettings(s *pb.StorageSettings) insight.StorageSettings {
	return insight.StorageSettings{
		Tariff:      insight.Tariff{Currency: s.Currency, HourlyPrices: slices.Clone(s.HourlyPrices)},
		CapacityKWh: s.CapacityKwh, InitialPct: s.InitialPct, ReservePct: s.ReservePct, MaxPct: s.MaxPct,
		ChargeKW: s.ChargeKw, DischargeKW: s.DischargeKw,
		ChargeEfficiency: s.ChargeEfficiency, DischargeEfficiency: s.DischargeEfficiency,
	}
}

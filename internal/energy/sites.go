package energy

import (
	"iot/internal/productmodel"
)

type SiteMetric struct {
	Value        *float64 `json:"value"`
	FreshDevices int      `json:"freshDevices"`
	StaleDevices int      `json:"staleDevices"`
}

type Site struct {
	SiteID    string                `json:"siteId"`
	ProductID string                `json:"productId"`
	Devices   int                   `json:"devices"`
	Metrics   map[string]SiteMetric `json:"metrics"`
}

// Only additive metrics qualify for a site sum. Storage and VPP meters
// remain in separate groups to avoid double-counting an aggregate meter.
var totals = []string{"activePowerKw", "availableEnergyKwh", "availableUpKw", "availableDownKw"}

func EmptyMetrics(product string) map[string]SiteMetric {
	metrics := map[string]SiteMetric{}
	model, _ := productmodel.Template(product)
	for _, key := range totals {
		if _, ok := model.FindMetric(key); ok {
			metrics[key] = SiteMetric{}
		}
	}
	return metrics
}

// AdditiveMetrics returns a copy so query construction cannot change site aggregation.
func AdditiveMetrics() []string { return append([]string(nil), totals...) }

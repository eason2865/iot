package energy

import (
	"testing"

	"iot/internal/productmodel"
)

func TestSiteMetricsAreAdditiveAndModelSpecific(t *testing.T) {
	for product, keys := range map[string][]string{
		productmodel.StorageProduct: {"activePowerKw", "availableEnergyKwh"},
		productmodel.VPPProduct:     {"activePowerKw", "availableUpKw", "availableDownKw"},
	} {
		metrics := EmptyMetrics(product)
		if len(metrics) != len(keys) {
			t.Fatalf("%s: %+v", product, metrics)
		}
		for _, key := range keys {
			if m, ok := metrics[key]; !ok || m.Value != nil {
				t.Errorf("%s: missing data for %s must remain unknown", product, key)
			}
		}
	}
}

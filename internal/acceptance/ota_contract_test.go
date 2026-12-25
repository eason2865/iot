package acceptance_test

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"iot/internal/ota/domain"
)

func TestOTARolloutConsoleLimits(t *testing.T) {
	code, err := os.ReadFile("../../web/src/features/fleet/ota.ts")
	if err != nil {
		t.Fatal(err)
	}
	for key, limit := range map[string]int{"maxDevices": domain.MaxDevices, "maxBatchMinutes": domain.MaxBatchMinutes} {
		if !strings.Contains(string(code), fmt.Sprintf("export const %s = %d;", key, limit)) {
			t.Errorf("console %s must match %d", key, limit)
		}
	}
}

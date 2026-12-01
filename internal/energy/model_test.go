package energy

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestProductMeasurements(t *testing.T) {
	battery, err := Measurements(StorageProduct, json.RawMessage(`{"soc":0,"activePowerKw":-12.5,"firmware":"v2"}`))
	if err != nil || len(battery) != 2 || battery["activePowerKw"] != -12.5 {
		t.Fatalf("battery measurements: %v, %v", battery, err)
	}
	for _, payload := range []string{`{"soc":101}`, `{"soc":null}`, `{"soc":"70"}`} {
		if _, err := Measurements(StorageProduct, json.RawMessage(payload)); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("invalid sample %q: %v", payload, err)
		}
	}
	if _, ok := FindMetric(VPPProduct, "soc"); ok {
		t.Fatal("storage measurement appeared in VPP model")
	}
	listed := Models()
	listed[0].Metrics[0].Unit = "wrong"
	field, ok := FindMetric(StorageProduct, "soc")
	if !ok || field.Unit != "%" {
		t.Fatal("model catalog modified by reader")
	}
}

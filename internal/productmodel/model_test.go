package productmodel

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestProductMeasurements(t *testing.T) {
	storage, _ := Template(StorageProduct)
	battery, err := storage.Measurements(json.RawMessage(`{"soc":0,"activePowerKw":-12.5,"firmware":"v2"}`))
	if err != nil || len(battery) != 2 || battery["activePowerKw"] != -12.5 {
		t.Fatalf("battery measurements: %v, %v", battery, err)
	}
	for _, payload := range []string{`{"soc":1e-400}`, `{"activePowerKw":-1E-400}`, `{"soc":101}`, `{"soc":null}`, `{"soc":"70"}`} {
		if _, err := storage.Measurements(json.RawMessage(payload)); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("invalid sample %q: %v", payload, err)
		}
	}
	if _, err := storage.Measurements(json.RawMessage(`{"soc":0e-400,"activePowerKw":1e-320}`)); err != nil {
		t.Fatal(err)
	}
	vpp, _ := Template(VPPProduct)
	if _, ok := vpp.FindMetric("soc"); ok {
		t.Fatal("storage measurement appeared in VPP model")
	}
	listed := Templates()
	listed[0].Metrics[0].Unit = "wrong"
	field, ok := storage.FindMetric("soc")
	if !ok || field.Unit != "%" {
		t.Fatal("model catalog modified by reader")
	}
}

func TestRejectMetricPathSegments(t *testing.T) {
	for _, key := range []string{".", ".."} {
		m, _ := Template(StorageProduct)
		m.Metrics[0].Key = key
		if m.Validate() == nil {
			t.Errorf("accepted metric %q", key)
		}
	}
}

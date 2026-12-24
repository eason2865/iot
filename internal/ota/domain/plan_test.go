package domain

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestValidateRollout(t *testing.T) {
	valid := func() *Plan {
		return &Plan{ID: uuid.NewString(), Tenant: "t", FirmwareID: strings.Repeat("a", 64), Devices: []string{"d"}, BatchSize: 1, FailureLimit: 1, BatchTimeoutMinutes: 10080}
	}
	if err := valid().Validate(); err != nil {
		t.Fatal(err)
	}
	for field, change := range map[string]func(*Plan){
		"UUID":  func(r *Plan) { r.ID = "bad" },
		"固件":    func(r *Plan) { r.FirmwareID = "bad" },
		"请选择":   func(r *Plan) { r.Devices = nil },
		"每批设备数": func(r *Plan) { r.BatchSize = 501 },
		"失败阈值":  func(r *Plan) { r.FailureLimit = 2 },
		"时限":    func(r *Plan) { r.BatchTimeoutMinutes++ },
		"重复":    func(r *Plan) { r.Devices = append(r.Devices, "d") },
	} {
		r := valid()
		change(r)
		if err := r.Validate(); err == nil || !strings.Contains(err.Error(), field) {
			t.Errorf("expected %s, got %v", field, err)
		}
	}
}

package ota

import (
	"strings"
	"testing"

	"github.com/google/uuid"

	pb "iot/proto/core/v1"
)

func TestValidateRollout(t *testing.T) {
	valid := func() *pb.CreateRolloutRequest {
		return &pb.CreateRolloutRequest{Id: uuid.NewString(), Tenant: "t", FirmwareId: strings.Repeat("a", 64), Devices: []string{"d"}, BatchSize: 1, FailureLimit: 1, BatchTimeoutMinutes: 10080}
	}
	if err := validateRollout(valid()); err != nil {
		t.Fatal(err)
	}
	for field, change := range map[string]func(*pb.CreateRolloutRequest){
		"UUID":  func(r *pb.CreateRolloutRequest) { r.Id = "bad" },
		"固件":    func(r *pb.CreateRolloutRequest) { r.FirmwareId = "bad" },
		"请选择":   func(r *pb.CreateRolloutRequest) { r.Devices = nil },
		"每批设备数": func(r *pb.CreateRolloutRequest) { r.BatchSize = 501 },
		"失败阈值":  func(r *pb.CreateRolloutRequest) { r.FailureLimit = 2 },
		"时限":    func(r *pb.CreateRolloutRequest) { r.BatchTimeoutMinutes++ },
		"重复":    func(r *pb.CreateRolloutRequest) { r.Devices = append(r.Devices, "d") },
	} {
		r := valid()
		change(r)
		if err := validateRollout(r); err == nil || !strings.Contains(err.Error(), field) {
			t.Errorf("expected %s, got %v", field, err)
		}
	}
}

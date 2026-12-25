package domain

import (
	"regexp"

	"iot/internal/contracts"
)

const (
	MaxDevices      = 500
	MaxBatchMinutes = 10080
)

type Invalid string

func (i Invalid) Error() string { return string(i) }

var planID = regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
var digest = regexp.MustCompile("^[0-9a-f]{64}$")

func ValidDigest(v string) bool { return digest.MatchString(v) }

// The ordered device list determines batch membership and is part of the idempotency key.
type Plan struct {
	Tenant              string   `json:"tenant"`
	ID                  string   `json:"id"`
	FirmwareID          string   `json:"firmware_id"`
	Devices             []string `json:"devices"`
	BatchSize           int32    `json:"batch_size"`
	FailureLimit        int32    `json:"failure_limit"`
	BatchTimeoutMinutes int32    `json:"batch_timeout_minutes"`
}

func (in Plan) Validate() error {
	if !planID.MatchString(in.ID) {
		return Invalid("发布任务 ID 必须为规范格式的 UUID")
	}
	switch {
	case !ValidDigest(in.FirmwareID):
		return Invalid("固件 ID 必须为 SHA-256 摘要")
	case len(in.Devices) == 0 || len(in.Devices) > MaxDevices:
		return Invalid("请选择 1–500 台设备")
	case in.BatchSize < 1 || in.BatchSize > MaxDevices:
		return Invalid("每批设备数必须为 1–500")
	case in.FailureLimit < 1 || in.FailureLimit > in.BatchSize:
		return Invalid("失败阈值必须在 1 和每批设备数之间")
	case in.BatchTimeoutMinutes < 1 || in.BatchTimeoutMinutes > MaxBatchMinutes:
		return Invalid("每批时限必须为 1–10080 分钟")
	}
	seen := map[string]bool{}
	for _, d := range in.Devices {
		if seen[d] || contracts.ValidateDeviceIdentity(in.Tenant, d) != nil {
			return Invalid("设备重复或标识无效")
		}
		seen[d] = true
	}
	return nil
}

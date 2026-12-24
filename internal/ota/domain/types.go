package domain

import (
	"errors"
	"time"
)

var (
	ErrNotFound    = errors.New("记录不存在")
	ErrUnsupported = errors.New("设备不支持 OTA 或已停用")
	ErrProduct     = errors.New("该租户没有支持 OTA 的此产品物模型版本")
)

type Conflict string

func (c Conflict) Error() string { return string(c) }

type Firmware struct {
	Product     string `json:"product"`
	Hardware    string `json:"hardware"`
	FromVersion string `json:"from_version"`
	Version     string `json:"version"`
	URL         string `json:"url"`
	SHA256      string `json:"sha256"`
	Size        int64  `json:"size"`
	Signature   string `json:"signature"`
}

type Release struct {
	ID       string
	Firmware Firmware
}

type Device struct{ Device, Product, Hardware, Version string }
type DeviceState struct{ Hardware, Version, LastJob, Status, TargetVersion string }
type Notification struct {
	Tenant, Job, Device string
	Lease               time.Time
}

type Assignment struct {
	Job, Status string
	Deadline    time.Time
	Firmware    Firmware
}

type Report struct {
	Tenant, Device, Job, Status, Detail, RunningVersion string
	InstallReady, SelfTestPassed                        bool
}

type TargetState struct {
	Phase, Detail, Hardware, RequiredHardware, Version string
	Expired                                            bool
}

// Accept distinguishes an idempotent report from a permitted transition.
func (s TargetState) Accept(in Report) (bool, error) {
	if err := in.Validate(); err != nil {
		return false, err
	}
	if in.Status == "installing" && !in.InstallReady {
		return false, Conflict("设备必须先确认本地安装条件")
	}
	if in.Status == "succeeded" && (in.RunningVersion != s.Version || !in.SelfTestPassed || s.Hardware != s.RequiredHardware) {
		return false, Conflict("成功回报需要匹配目标固件、硬件并通过启动自检")
	}
	if s.Phase == in.Status && s.Detail == in.Detail && (s.Phase != "installing" || !s.Expired) {
		return false, nil
	}
	if s.Expired || s.Phase != "downloading" && s.Phase != "installing" || in.Status == "succeeded" && s.Phase != "installing" {
		return false, Conflict("任务已过期或升级阶段无效")
	}
	return true, nil
}

type Summary struct {
	ID, Product, Version, Status, FirmwareID string
	Batch, Revision                          int32
	CreatedAt                                time.Time
}

type Target struct {
	Device, Status, Detail string
	Batch                  int32
}

type Detail struct {
	Rollout Summary
	Targets []Target
}

type InventoryFilter struct{ Tenant, After, FirmwareID, DevicePrefix string }

type Page[T any] struct {
	Items []T
	Next  string
}

package domain

import (
	"regexp"

	"iot/internal/contracts"
)

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$`)

func Identifier(value string) bool { return identifier.MatchString(value) }

type Offer struct {
	Assignment
	Product, Rollout, Notification string
}

// Pausing blocks new assignments. A device already downloading or installing
// can still finish the task it was given.
func (o Offer) Available() bool {
	return o.Status == "downloading" || o.Status == "installing" || o.Status == "ready" && o.Rollout == "running"
}

func (o Offer) Compatible(in Device) bool {
	f := o.Firmware
	return o.Product == f.Product && in.Hardware == f.Hardware && (in.Version == f.FromVersion || o.Status == "installing" && in.Version == f.Version)
}

func (in Report) Validate() error {
	if in.Detail != "" && contracts.ValidateStorageField("detail", in.Detail, 512) != nil {
		return Invalid("升级说明无效")
	}
	if in.Status != "installing" && in.Status != "failed" && in.Status != "succeeded" {
		return Invalid("未知升级阶段")
	}
	return nil
}

package pgstore

import (
	"iot/internal/command"
	"iot/internal/device"
	"iot/internal/readmodel"
)

func tenantListBytes(t device.Tenant) int { return readmodel.ListBytes(t, len(t.ID)+len(t.Name)) }
func deviceListBytes(d device.Device) int {
	return readmodel.ListBytes(d, len(d.TenantID)+len(d.DeviceID)+len(d.ProductID))
}

func commandListBytes(c command.Record) int {
	stored := len(c.ID) + len(c.TenantID) + len(c.DeviceID) + len(c.Status) + len(c.Payload)
	if c.Result != nil {
		stored += len(c.Result.Payload) + len(c.Result.ErrorCode)
	}
	return readmodel.ListBytes(c, stored)
}

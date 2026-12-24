package pgstore

import (
	"encoding/json"

	"iot/internal/command"
	"iot/internal/device"
	"iot/internal/readmodel"
	"iot/internal/telemetry"
)

type responsePageBudget struct{ used int }

func (b *responsePageBudget) accept(bytes, count, limit int) (bool, error) {
	if count >= limit {
		return false, nil
	}
	if bytes > readmodel.ListContentBytes-b.used {
		if count == 0 {
			return false, readmodel.ErrListItemTooLarge
		}
		return false, nil
	}
	b.used += bytes
	return true, nil
}

func listBytes(item any, stored int) int {
	encoded, err := json.Marshal(item)
	if err != nil {
		return readmodel.MaxListResponseBytes
	}
	return max(len(encoded), stored) + 512
}

func tenantListBytes(t device.Tenant) int { return listBytes(t, len(t.ID)+len(t.Name)) }
func deviceListBytes(d device.Device) int {
	return listBytes(d, len(d.TenantID)+len(d.DeviceID)+len(d.ProductID))
}

func commandListBytes(c command.Record) int {
	stored := len(c.ID) + len(c.TenantID) + len(c.DeviceID) + len(c.Status) + len(c.Payload)
	if c.Result != nil {
		stored += len(c.Result.Payload) + len(c.Result.ErrorCode)
	}
	return listBytes(c, stored)
}

func telemetryListBytes(t telemetry.Record) int {
	return listBytes(t, len(t.MsgID)+len(t.TenantID)+len(t.DeviceID)+len(t.Type)+len(t.Version)+len(t.Payload))
}

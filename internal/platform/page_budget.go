package platform

import (
	"encoding/json"
	"errors"

	"iot/internal/telemetry"
)

// Leave room below gRPC's default 4 MiB ceiling for the response and cursor.
// Budget both the original bytes carried by protobuf and the escaped HTTP
// representation. In particular, a single '&' expands to six JSON bytes.
const MaxListResponseBytes = 2 << 20
const listContentBytes = MaxListResponseBytes - 4096

var ErrListItemTooLarge = errors.New("stored record exceeds the list response budget; operator repair is required")

type responsePageBudget struct{ used int }

func (b *responsePageBudget) accept(bytes, count, limit int) (bool, error) {
	if count >= limit {
		return false, nil
	}
	if bytes > listContentBytes-b.used {
		if count == 0 {
			return false, ErrListItemTooLarge
		}
		return false, nil
	}
	b.used += bytes
	return true, nil
}

func listBytes(item any, stored int) int {
	encoded, err := json.Marshal(item)
	if err != nil {
		return MaxListResponseBytes
	}
	return max(len(encoded), stored) + 512
}

func tenantListBytes(t Tenant) int { return listBytes(t, len(t.ID)+len(t.Name)) }
func deviceListBytes(d Device) int {
	return listBytes(d, len(d.TenantID)+len(d.DeviceID)+len(d.ProductID))
}
func commandListBytes(c Command) int {
	stored := len(c.ID) + len(c.TenantID) + len(c.DeviceID) + len(c.Status) + len(c.Payload)
	if c.Result != nil {
		stored += len(c.Result.Payload) + len(c.Result.ErrorCode)
	}
	return listBytes(c, stored)
}
func telemetryListBytes(t telemetry.Record) int {
	return listBytes(t, len(t.MsgID)+len(t.TenantID)+len(t.DeviceID)+len(t.Type)+len(t.Version)+len(t.Payload))
}

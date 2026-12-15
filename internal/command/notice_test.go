package command

import (
	"encoding/json"
	"testing"
)

func TestDecodeNotice(t *testing.T) {
	valid := Notice{ID: "cmd-1", TenantID: "site", DeviceID: "meter", DispatchAttempts: 1}
	for _, n := range []Notice{
		valid,
		{ID: "bad/id", TenantID: "site", DeviceID: "meter", DispatchAttempts: 1},
		{ID: "cmd-1", DeviceID: "meter", DispatchAttempts: 1},
		{ID: "cmd-1", TenantID: "site", DeviceID: "bad/device", DispatchAttempts: 1},
		{ID: "cmd-1", TenantID: "site", DeviceID: "meter"},
	} {
		raw, err := json.Marshal(n)
		if err != nil {
			t.Fatal(err)
		}
		got, err := DecodeNotice(raw)
		if n == valid {
			if err != nil || got != n {
				t.Fatal(got, err)
			}
		} else if err == nil {
			t.Errorf("accepted invalid notice %+v", n)
		}
	}
}

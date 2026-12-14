package device_test

import (
	"testing"

	"iot/internal/device"
)

func TestAccessWithdrawal(t *testing.T) {
	site := "west"
	for _, tc := range []struct {
		update    device.Update
		withdrawn bool
	}{
		{device.Update{SiteID: &site}, false}, {device.Update{Lifecycle: "active"}, false},
		{device.Update{Revoke: true}, true}, {device.Update{Lifecycle: "disabled"}, true}, {device.Update{Lifecycle: "retired"}, true},
	} {
		c, err := tc.update.Prepare()
		if err != nil || c.Withdrawn() != tc.withdrawn {
			t.Errorf("%+v: withdrawn=%t err=%v", tc.update, c.Withdrawn(), err)
		}
	}
}
func TestInvalidChangeRejectedBeforeTransaction(t *testing.T) {
	badSite := "invalid/site"
	for _, update := range []device.Update{{SiteID: &badSite}, {Lifecycle: "missing"}, {Revoke: true, Secret: "1234567890abcdef"}, {Secret: "short"}} {
		if _, err := update.Prepare(); err == nil {
			t.Errorf("accepted %+v", update)
		}
	}
}

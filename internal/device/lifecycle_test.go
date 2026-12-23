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
		{device.Update{Revision: 1, SiteID: &site}, false}, {device.Update{Revision: 1, Lifecycle: "active"}, false},
		{device.Update{Revision: 1, Revoke: true}, true}, {device.Update{Revision: 1, Lifecycle: "disabled"}, true}, {device.Update{Revision: 1, Lifecycle: "retired"}, true},
	} {
		c, err := tc.update.Prepare()
		if err != nil || c.Withdrawn() != tc.withdrawn {
			t.Errorf("%+v: withdrawn=%t err=%v", tc.update, c.Withdrawn(), err)
		}
	}
}
func TestInvalidChangeRejectedBeforeTransaction(t *testing.T) {
	badSite := "invalid/site"
	for _, update := range []device.Update{{Revision: 1}, {Revision: 1, Lifecycle: "retired", Secret: "1234567890abcdef"}, {Lifecycle: "active"}, {Revision: 1, SiteID: &badSite}, {Revision: 1, Lifecycle: "missing"}, {Revision: 1, Revoke: true, Secret: "1234567890abcdef"}, {Revision: 1, Secret: "short"}} {
		if _, err := update.Prepare(); err == nil {
			t.Errorf("accepted %+v", update)
		}
	}
}

func TestPreparedChangeUsesValidatedSite(t *testing.T) {
	site := "west"
	input := device.Update{Revision: 3, SiteID: &site}
	change, err := input.Prepare()
	if err != nil {
		t.Fatal(err)
	}
	site = "invalid/site"
	if change.SiteID == nil || *change.SiteID != "west" || change.Revision != 3 {
		t.Fatal("prepared site changed after validation")
	}
}

package application

import (
	"context"
	"errors"
	"slices"
	"testing"

	"iot/internal/device"
)

type lifecycleLog struct {
	calls []string
	fail  error
}

func (l *lifecycleLog) Apply(device.Change) error { l.calls = append(l.calls, "lock"); return nil }
func (l *lifecycleLog) WithdrawOTA() error        { l.calls = append(l.calls, "ota"); return nil }
func (l *lifecycleLog) WithdrawAlarms(retired bool) error {
	if retired {
		l.calls = append(l.calls, "close")
	} else {
		l.calls = append(l.calls, "reset")
	}
	return l.fail
}
func (l *lifecycleLog) RevokeCommands() error { l.calls = append(l.calls, "commands"); return nil }

func TestWithdrawalOrder(t *testing.T) {
	site := "other"
	for _, tc := range []struct {
		update device.Update
		fail   error
		want   []string
	}{
		{device.Update{SiteID: &site}, nil, []string{"lock"}},
		{device.Update{Revoke: true}, nil, []string{"lock", "ota", "reset", "commands"}},
		{device.Update{Lifecycle: "disabled"}, nil, []string{"lock", "ota", "reset", "commands"}},
		{device.Update{Lifecycle: "retired"}, nil, []string{"lock", "ota", "close", "commands"}},
		{device.Update{Lifecycle: "retired"}, errors.New("alarm outbox failed"), []string{"lock", "ota", "close"}},
	} {
		tc.update.Revision = 1
		log := &lifecycleLog{fail: tc.fail}
		err := Update(t.Context(), func(_ context.Context, _, _ string, run func(*lifecycleLog) error) error { return run(log) }, "t", "d", tc.update)
		if err != tc.fail || !slices.Equal(tc.want, log.calls) {
			t.Fatal(tc, log.calls, err)
		}
	}
}
